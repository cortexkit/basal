//! Exercise the memory keeper package with synthetic bodies that
//! have the same counts, fields and near-cap size as Magic Context's samples.
mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use basal_core::{NoHooks, RunState, events::Notice};
use basal_host::mock::MockHost;
use basal_host::{
    CallClass, CallRequest, CardDecision, CompletionSink, Dispatched, EventBody, EventDecl,
    EventOrigin, Host, HostOutcome, InstallStatus, MockCatalog, MockConsent, OpDecl, OpKind,
    TransportError,
};
use basal_module::{caller::Caller, module::Hosts};
use basal_proto::{CallKind, JsonText};
use common::{Fixture, Options, fixture};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const PACKAGE: &str = "cortexkit--flow-memory-keeper-list";
const MANIFEST: &str = include_str!("../../../packages/flow-memory-keeper-list/manifest.json");
const SCRIPT: &str = include_str!("../../../packages/flow-memory-keeper-list/flow.js");
const ALFONSO_A: &str = "agent_47120287c700722b";
const ALFONSO_B: &str = "agent_d1e7002e2c9b9f43";
const PROJECT: &str = "pj-synthetic";
const DATE: &str = "2026-12-13";
const EVENT_KEY: &str = "pj-synthetic:2026-12-13";
const BODY_BYTES: usize = 24_000;
const DETAIL_MAX: usize = 120;
const CALL_SHAPE: &str = "Act on an item with ctx_memory: accept or keep a proposal as {\"action\":\"accept\"|\"keep\",\"category\":\"\",\"content\":\"\",\"ids\":[memory, proposal]}; undo an applied change with {\"action\":\"restore\",\"category\":\"\",\"content\":\"\",\"ids\":[memory, revision]}";

fn sha256(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

fn evidence(id: u64, confidence: u64, note: &str, verdict: &str) -> Value {
    json!({
        "confidence": confidence,
        "evidence": [{
            "kind": "memory",
            "ref": id.to_string(),
            "shows": "Invented evidence for a synthetic keeper decision; no real memory text."
        }],
        "id": id,
        "note": note,
        "proof": "record",
        "route": {
            "model": {"model": "synthetic-model", "provider": "synthetic", "variant": "test"},
            "route_key": "synthetic/test",
            "runner": "synthetic"
        },
        "verdict": verdict
    })
}

fn calls(action: &str, second_action: Option<&str>, id: u64, revision: u64) -> Value {
    let call = |action: &str| json!({"action": action, "category": "", "content": "", "ids": [id, revision]});
    match second_action {
        Some(second) => json!({"accept": call(action), "decline": call(second)}),
        None => json!({"restore": call(action)}),
    }
}

fn proposal(index: u64, truncated: bool) -> Value {
    let id = 5_000 + index;
    let revision = index + 1;
    let verdict = if index.is_multiple_of(3) {
        "rewrite"
    } else {
        "retire"
    };
    let confidence = 50 + (index % 46);
    let calls = calls("accept", Some("keep"), id, revision);
    if truncated {
        return json!({
            "calls": calls,
            "confidence": confidence,
            "id": id,
            "proposal_id": revision,
            "truncated": format!("See ctx_memory get for memory {id}"),
            "verdict": verdict
        });
    }
    let note = format!(
        "Synthetic keeper note {index}: the invented evidence supports this decision and uses extra detail"
    );
    let new_text = (verdict == "rewrite").then(|| {
        format!(
            "Invented replacement memory {index}: use the synthetic release gate, keep the branch filter, and record the invented rationale without polling in a loop."
        )
    });
    json!({
        "calls": calls,
        "confidence": confidence,
        "evidence": evidence(id, confidence, &note, verdict),
        "id": id,
        "new_text": new_text,
        "old_text": format!("Invented previous memory {index}: the old synthetic instruction used a slower release path."),
        "proposal_id": revision,
        "reason": "confidence below 90",
        "verdict": verdict
    })
}

fn change(index: u64) -> Value {
    let id = 6_000 + index;
    let verdict = if index.is_multiple_of(3) {
        "rewrite"
    } else {
        "restore"
    };
    let confidence = 90 + (index % 6);
    let note =
        format!("Synthetic change note {index}: invented evidence justified this keeper decision");
    let new_text = (verdict == "rewrite").then(|| {
        format!(
            "Invented applied replacement {index}: keep the synthetic gate and its branch filter, with enough replacement detail to exercise clipping."
        )
    });
    json!({
        "archived_revision": 2,
        "calls": calls("restore", None, id, 2),
        "confidence": confidence,
        "decision_key": format!("synthetic-run:keeper:{index}:{id}"),
        "evidence": evidence(id, confidence, &note, verdict),
        "id": id,
        "new_text": new_text,
        "old_text": format!("Invented archived memory {index}: this synthetic text was superseded by the keeper."),
        "reason": "Synthetic routing reason, not the keeper note",
        "verdict": verdict
    })
}

/// An applied text change as Magic Context sends it: no `archived_revision`
/// and no `calls`, because ctx_memory's restore only brings back archived
/// memories and this change archived nothing.
fn text_change(id: u64) -> Value {
    let note = "Synthetic shorten note: invented evidence showed the memory was wordy";
    json!({
        "confidence": 93,
        "decision_key": format!("synthetic-run:keeper:shorten:{id}"),
        "evidence": evidence(id, 93, note, "shorten"),
        "id": id,
        "new_text": "Invented shorter memory: use the synthetic gate.",
        "old_text": "Invented longer memory: always use the synthetic gate, which is the gate to use.",
        "reason": "Synthetic routing reason, not the keeper note",
        "verdict": "shorten"
    })
}

fn undecided(index: u64) -> Value {
    json!({
        "id": 7_000 + index,
        "confidence": 40 + index,
        "reason": format!("Invented uncertainty {index}: synthetic evidence was inconclusive"),
        "verdict": "undecided"
    })
}

fn pad_body(mut body: Value) -> Value {
    let bytes = body.to_string().len();
    assert!(
        bytes < BODY_BYTES,
        "unpadded synthetic body is {bytes} bytes"
    );
    let old = body["changes"][0]["old_text"].as_str().unwrap().to_owned();
    // ASCII padding changes the serialized length by exactly the missing amount.
    body["changes"][0]["old_text"] = json!(format!("{old}{}", "x".repeat(BODY_BYTES - bytes)));
    assert_eq!(body.to_string().len(), BODY_BYTES);
    body
}

fn proposals_fixture() -> Value {
    let mut proposals: Vec<_> = (0..17).map(|index| proposal(index, false)).collect();
    // Magic Context drops large evidence and text fields when the body reaches
    // its cap, but keeps the decision and both calls.
    proposals[16] = proposal(16, true);
    pad_body(json!({
        "project_id": PROJECT,
        "list_date": DATE,
        "proposals": proposals,
        "changes": (0..4).map(change).collect::<Vec<_>>(),
        "could_not_decide": (0..3).map(undecided).collect::<Vec<_>>()
    }))
}

fn changes_fixture() -> Value {
    pad_body(json!({
        "project_id": PROJECT,
        "list_date": DATE,
        "proposals": [],
        "changes": (0..17).map(change).collect::<Vec<_>>(),
        "could_not_decide": []
    }))
}

fn keys(value: &Value) -> BTreeSet<&str> {
    value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect()
}

fn assert_fixture_shape(body: &Value, proposals: usize, changes: usize, undecided: usize) {
    assert_eq!(body.to_string().len(), BODY_BYTES);
    assert!(body.to_string().len() <= 24 * 1024);
    assert_eq!(
        keys(body),
        BTreeSet::from([
            "could_not_decide",
            "changes",
            "list_date",
            "project_id",
            "proposals"
        ])
    );
    assert_eq!(body["proposals"].as_array().unwrap().len(), proposals);
    assert_eq!(body["changes"].as_array().unwrap().len(), changes);
    assert_eq!(
        body["could_not_decide"].as_array().unwrap().len(),
        undecided
    );
    let proposal_keys = BTreeSet::from([
        "calls",
        "confidence",
        "evidence",
        "id",
        "new_text",
        "old_text",
        "proposal_id",
        "reason",
        "verdict",
    ]);
    for item in body["proposals"].as_array().unwrap() {
        if item.get("truncated").is_some() {
            assert_eq!(
                keys(item),
                BTreeSet::from([
                    "calls",
                    "confidence",
                    "id",
                    "proposal_id",
                    "truncated",
                    "verdict"
                ])
            );
        } else {
            assert_eq!(keys(item), proposal_keys);
        }
    }
    let change_keys = BTreeSet::from([
        "archived_revision",
        "calls",
        "confidence",
        "decision_key",
        "evidence",
        "id",
        "new_text",
        "old_text",
        "reason",
        "verdict",
    ]);
    for item in body["changes"].as_array().unwrap() {
        assert_eq!(keys(item), change_keys);
    }
    for item in body["could_not_decide"].as_array().unwrap() {
        assert_eq!(
            keys(item),
            BTreeSet::from(["confidence", "id", "reason", "verdict"])
        );
    }
}

struct KeeperHost {
    mock: MockHost,
    body: String,
    requests: Mutex<Vec<Value>>,
}

impl KeeperHost {
    fn new(body: &Value) -> Self {
        Self {
            mock: MockHost::default(),
            body: body.to_string(),
            requests: Mutex::new(Vec::new()),
        }
    }

    fn answer(&self, request: &CallRequest) -> Option<HostOutcome> {
        let CallKind::Op { module, op } = &request.kind else {
            return None;
        };
        assert_eq!(module, "magic-context");
        assert_eq!(op, "events_get");
        let args: Value = serde_json::from_str(request.args.as_str()).unwrap();
        let actual = json!({"method": op, "params": args});
        assert_eq!(
            actual,
            json!({
                "method": "events_get",
                "params": {"event_key": EVENT_KEY, "event_name": "memory_keeper_list", "version": 1}
            })
        );
        self.requests.lock().unwrap().push(actual);
        // The production transport gives the script the result's parsed body,
        // not this management reply envelope or a second wrapper around it.
        Some(HostOutcome::fulfilled(
            JsonText::new(
                json!({
                    "body": self.body,
                    "digest": sha256(&self.body),
                    "event_key": EVENT_KEY,
                    "event_name": "memory_keeper_list",
                    "published_at": 1_777_593_600_000_i64
                })
                .to_string(),
            )
            .unwrap(),
        ))
    }
}

impl Host for KeeperHost {
    fn supports_core_capability(&self, capability: &str) -> bool {
        capability == basal_host::core_host::FLOW_DIGEST_REPLACE_KEY_V1
    }

    fn classify(&self, kind: &CallKind) -> CallClass {
        self.mock.classify(kind)
    }

    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        if let Some(outcome) = self.answer(request) {
            return Ok(Dispatched::Completed(outcome));
        }
        self.mock.dispatch(request)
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
    host: Arc<KeeperHost>,
    catalog: Arc<MockCatalog>,
    consent: Arc<MockConsent>,
}

impl Test {
    fn new(body: &Value, options: Options) -> Self {
        let host = Arc::new(KeeperHost::new(body));
        let catalog = Arc::new(MockCatalog::standard());
        catalog.add_named_agent(ALFONSO_A, "Alfonso A");
        catalog.add_named_agent(ALFONSO_B, "Alfonso B");
        catalog.set_flow_capable("magic-context", true);
        catalog.set_op(
            "magic-context",
            "events_get",
            OpDecl {
                kind: Some(OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        );
        let consent = Arc::new(MockConsent::new());
        let f = fixture(
            "memory-keeper-list-package",
            Options {
                hosts: Some(Hosts {
                    host: host.clone(),
                    catalog: catalog.clone(),
                    consent: consent.clone(),
                    transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
                    hooks: Arc::new(NoHooks),
                }),
                ..options
            },
        );
        let test = Self {
            f,
            host,
            catalog,
            consent,
        };
        test.declare_event(&["event_key", "project_id", "agent"]);
        test
    }

    fn declare_event(&self, headers: &[&str]) {
        self.catalog.set_event(
            "magic-context",
            "memory_keeper_list",
            1,
            EventDecl {
                headers: headers.iter().map(|header| (*header).into()).collect(),
                origin: EventOrigin::External,
                body: EventBody::Resolved {
                    resolve_op: "events_get".into(),
                },
            },
        );
    }

    fn register(&self) -> Result<Value, basal_module::ops::OpError> {
        self.f.module.handle(
            &Caller::Core,
            "package.register",
            json!({"manifest": MANIFEST, "script": SCRIPT}),
        )
    }

    fn ensure_copy(&self) -> String {
        let registration = self.register().unwrap();
        let card = registration["card_id"].as_str().unwrap();
        assert!(self.consent.decide(card, CardDecision::Approve, "operator"));
        self.f
            .module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({"package": PACKAGE, "version": 5, "agent_id": ALFONSO_A, "generation": 1}),
            )
            .unwrap()["flow_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn admit(&self, agent: Option<&str>) -> usize {
        let mut headers = BTreeMap::from([
            ("Ck-Content-Digest".to_owned(), sha256(&self.host.body)),
            ("Nats-Msg-Id".to_owned(), EVENT_KEY.to_owned()),
            ("event_key".to_owned(), EVENT_KEY.to_owned()),
            ("project_id".to_owned(), PROJECT.to_owned()),
        ]);
        if let Some(agent) = agent {
            headers.insert("agent".into(), agent.into());
        }
        let now = self.f.clock.now_ms();
        self.host.mock.set_clock(now as f64);
        self.f
            .module
            .rt
            .admit_events(&[Notice {
                published_at_ms: now,
                subject: "ck.box_test.event.magic-context.memory_keeper_list.v1".into(),
                event_key: EVENT_KEY.into(),
                digest: headers["Ck-Content-Digest"].clone(),
                headers,
            }])
            .unwrap()
            .admitted
    }

    fn run_one(&self, flow_id: &str) {
        let startable = self.f.module.rt.startable().unwrap();
        assert_eq!(startable.len(), 1, "{startable:?}");
        let (run_id, _) = &startable[0];
        assert_eq!(self.f.module.rt.run(run_id).unwrap().flow_id, flow_id);
        self.f.module.engine.run_until_idle(100).unwrap();
        let done = self.f.module.rt.run(run_id).unwrap();
        assert_eq!(done.state, RunState::Succeeded, "{done:#?}");
        assert_eq!(self.host.requests.lock().unwrap().len(), 1);
    }

    fn digests(&self) -> Vec<Value> {
        self.host
            .mock
            .effects()
            .iter()
            .filter(|effect| effect.op == "sink.digest")
            .map(|effect| serde_json::from_str(&effect.args).unwrap())
            .collect()
    }
}

fn clipped(text: &str) -> String {
    // Every synthetic detail is ASCII, so this independently checks the flow's
    // UTF-8 clipping without needing a Unicode test fixture with private text.
    assert!(text.is_ascii());
    if text.len() <= DETAIL_MAX {
        text.to_owned()
    } else {
        format!("{}…", &text[..DETAIL_MAX - 3])
    }
}

fn detail_keys(body: &Value, excerpts: bool) -> Vec<String> {
    let mut keys = Vec::new();
    for (prefix, field) in [("p", "proposals"), ("c", "changes")] {
        for (index, item) in body[field].as_array().unwrap().iter().enumerate() {
            if item.get("truncated").is_some() {
                continue;
            }
            let present = if excerpts {
                item["verdict"] == "rewrite"
                    && item["new_text"]
                        .as_str()
                        .is_some_and(|text| !text.is_empty())
            } else {
                item["evidence"]["note"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty())
            };
            if present {
                keys.push(format!(
                    "{prefix}{index}:{}",
                    if excerpts { "new" } else { "note" }
                ));
            }
        }
    }
    keys
}

fn expected_block(item: &Value, kind: &str, key: &str, cuts: &BTreeSet<String>) -> String {
    let mut rendered = format!(
        "- {} {} ({})",
        item["id"],
        item["verdict"].as_str().unwrap(),
        item["confidence"]
    );
    let mut details = Vec::new();
    if let Some(truncated) = item.get("truncated").and_then(Value::as_str) {
        details.push(clipped(truncated));
    } else {
        if !cuts.contains(&format!("{key}:note")) {
            let note = clipped(item["evidence"]["note"].as_str().unwrap_or_default());
            if !note.is_empty() {
                details.push(note);
            }
        }
        if !cuts.contains(&format!("{key}:new"))
            && item["verdict"] == "rewrite"
            && let Some(new_text) = item["new_text"].as_str()
        {
            let new_text = clipped(new_text);
            if !new_text.is_empty() {
                details.push(format!("[new: {new_text}]"));
            }
        }
    }
    if !details.is_empty() {
        rendered.push_str(&format!(": {}", details.join(" ")));
    }
    let ids = if kind == "proposal" {
        &item["calls"]["accept"]["ids"]
    } else {
        &item["calls"]["restore"]["ids"]
    };
    rendered.push_str(&format!(" — ids {ids}"));
    rendered
}

fn expected_body(body: &Value, cut_excerpts: usize, cut_notes: usize) -> String {
    let mut cuts = BTreeSet::new();
    for (excerpts, count) in [(true, cut_excerpts), (false, cut_notes)] {
        cuts.extend(detail_keys(body, excerpts).into_iter().rev().take(count));
    }
    let proposals = body["proposals"].as_array().unwrap();
    let changes = body["changes"].as_array().unwrap();
    let undecided = body["could_not_decide"].as_array().unwrap();
    let mut sections = vec![CALL_SHAPE.to_owned()];
    if !proposals.is_empty() {
        sections.push(format!(
            "Proposals:\n{}",
            proposals
                .iter()
                .enumerate()
                .map(|(index, item)| expected_block(item, "proposal", &format!("p{index}"), &cuts))
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    if !changes.is_empty() {
        sections.push(format!(
            "Applied changes:\n{}",
            changes
                .iter()
                .enumerate()
                .map(|(index, item)| expected_block(item, "change", &format!("c{index}"), &cuts))
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    if !undecided.is_empty() {
        sections.push(format!(
            "Undecided memory ids: {}",
            undecided
                .iter()
                .map(|item| item["id"].to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if !cuts.is_empty() {
        sections.push(format!(
            "{} details cut to fit; ctx_memory get <id> shows them.",
            cuts.len()
        ));
    }
    sections.push(format!(
        "{} proposals, {} changes, {} undecided.",
        proposals.len(),
        changes.len(),
        undecided.len()
    ));
    sections.join("\n\n")
}

fn required_cuts(body: &Value) -> (usize, usize) {
    let excerpt_count = detail_keys(body, true).len();
    let note_count = detail_keys(body, false).len();
    let mut excerpts = 0;
    let mut notes = 0;
    while expected_body(body, excerpts, notes).len() > 4096 && excerpts < excerpt_count {
        excerpts += 1;
    }
    while expected_body(body, excerpts, notes).len() > 4096 && notes < note_count {
        notes += 1;
    }
    (excerpts, notes)
}

fn assert_digest_limits(digest: &Value) {
    let item = &digest["item"];
    assert!(item["title"].as_str().unwrap().chars().count() <= 200);
    assert!(item["body"].as_str().unwrap().len() <= 4096);
    assert!(serde_json::to_vec(&item["data"]).unwrap().len() <= 8192);
    assert!(serde_json::to_vec(item).unwrap().len() <= 16384);
    assert!(digest["replace_key"].as_str().unwrap().len() <= 200);
}

fn assert_common_digest_fields(digest: &Value) {
    assert_eq!(digest["agent"], ALFONSO_A);
    assert_eq!(digest["action"], "wake");
    assert_eq!(digest["replace_key"], EVENT_KEY);
    assert_eq!(
        digest["item"]["data"],
        json!({"project_id": PROJECT, "list_date": DATE})
    );
    assert_digest_limits(digest);
}

#[test]
fn memory_keeper_list_package_preserves_all_calls_in_the_large_proposal_digest() {
    let body = proposals_fixture();
    assert_fixture_shape(&body, 17, 4, 3);
    let (cut_excerpts, cut_notes) = (0, 0);
    assert_eq!(required_cuts(&body), (0, 0));
    let expected = expected_body(&body, 0, 0);
    assert!(expected.len() <= 4096, "compact digest must fit");
    assert_eq!(cut_notes, 0, "every keeper note should fit");

    let t = Test::new(&body, Options::with_worker());
    let flow_id = t.ensure_copy();
    for agent in [Some(ALFONSO_B), None] {
        assert_eq!(t.admit(agent), 0, "agent header {agent:?}");
        assert!(t.f.module.rt.startable().unwrap().is_empty());
    }
    assert!(t.digests().is_empty());
    assert_eq!(t.admit(Some(ALFONSO_A)), 1);
    t.run_one(&flow_id);

    let digests = t.digests();
    assert_eq!(digests.len(), 1, "{digests:#?}");
    let digest = &digests[0];
    assert_common_digest_fields(digest);
    assert_eq!(
        digest["item"]["title"],
        "Memory keeper pj-synthetic 2026-12-13: 17 proposals, 4 changes, 3 undecided"
    );
    assert_eq!(digest["item"]["body"].as_str().unwrap(), expected);
    let rendered = digest["item"]["body"].as_str().unwrap();
    assert!(rendered.starts_with(CALL_SHAPE));
    assert!(rendered.contains("- 5000 rewrite (50): Synthetic keeper note 0"));
    assert!(rendered.contains(" — ids [5000,1]"));
    assert!(rendered.contains("See ctx_memory get for memory 5016"));
    assert!(!rendered.contains("confidence below 90"));
    assert!(!rendered.contains("accept ctx_memory"));
    assert!(!rendered.contains("keep ctx_memory"));
    assert!(!rendered.contains("restore ctx_memory"));
    assert!(rendered.ends_with("17 proposals, 4 changes, 3 undecided."));
    if cut_excerpts > 0 {
        assert!(rendered.contains(&format!(
            "{cut_excerpts} details cut to fit; ctx_memory get <id> shows them."
        )));
    }
    println!(
        "SYNTHETIC 17/4/3 event_body_bytes={} digest_body_bytes={} digest_item_bytes={} excerpt_cuts={} note_cuts={}\nTITLE: {}\n{}",
        body.to_string().len(),
        rendered.len(),
        serde_json::to_vec(&digest["item"]).unwrap().len(),
        cut_excerpts,
        cut_notes,
        digest["item"]["title"].as_str().unwrap(),
        rendered
    );
}

#[test]
fn memory_keeper_list_package_cuts_excerpts_then_notes_from_the_end() {
    let proposals = (0..27)
        .map(|index| {
            let mut item = proposal(index, false);
            // Keep the optional digest details large while bounding irrelevant
            // evidence and old text so this stress event also respects the source cap.
            item["old_text"] = json!("");
            item["evidence"]["evidence"] = json!([]);
            item
        })
        .collect::<Vec<_>>();
    let body = json!({
        "project_id": PROJECT,
        "list_date": DATE,
        "proposals": proposals,
        "changes": (0..4).map(change).collect::<Vec<_>>(),
        "could_not_decide": (0..3).map(undecided).collect::<Vec<_>>()
    });
    assert!(body.to_string().len() <= 24 * 1024);
    assert_eq!(required_cuts(&body), (11, 4));
    let (cut_excerpts, cut_notes) = (11, 4);
    assert_eq!(cut_excerpts, detail_keys(&body, true).len());
    assert!(cut_notes > 0, "stress fixture must cut trailing notes too");
    let expected = expected_body(&body, cut_excerpts, cut_notes);
    assert!(expected.len() <= 4096);

    let t = Test::new(&body, Options::with_worker());
    let flow_id = t.ensure_copy();
    assert_eq!(t.admit(Some(ALFONSO_A)), 1);
    t.run_one(&flow_id);
    let digests = t.digests();
    assert_eq!(digests.len(), 1, "{digests:#?}");
    assert_digest_limits(&digests[0]);
    let rendered = digests[0]["item"]["body"].as_str().unwrap();
    assert_eq!(rendered, expected);
    assert!(!rendered.contains("[new:"));
    assert!(rendered.contains("Synthetic keeper note 0:"));
    assert!(!rendered.contains("Synthetic change note 3:"));
    assert!(rendered.contains(&format!(
        "{} details cut to fit; ctx_memory get <id> shows them.",
        cut_excerpts + cut_notes
    )));
    for item in body["proposals"].as_array().unwrap() {
        assert!(rendered.contains(&format!(
            "- {} {} ({})",
            item["id"],
            item["verdict"].as_str().unwrap(),
            item["confidence"]
        )));
        assert!(rendered.contains(&format!(" — ids {}", item["calls"]["accept"]["ids"])));
    }
    assert!(rendered.ends_with("27 proposals, 4 changes, 3 undecided."));
    println!(
        "SYNTHETIC STRESS digest_body_bytes={} excerpt_cuts={} note_cuts={}",
        rendered.len(),
        cut_excerpts,
        cut_notes
    );
}

#[test]
fn memory_keeper_list_package_renders_empty_proposals_and_applied_changes() {
    let body = changes_fixture();
    assert_fixture_shape(&body, 0, 17, 0);
    let (cut_excerpts, cut_notes) = required_cuts(&body);
    assert_eq!((cut_excerpts, cut_notes), (0, 0));
    let expected = expected_body(&body, 0, 0);
    assert!(
        expected.len() <= 4096,
        "applied-change notes and excerpts should fit: {}",
        expected.len()
    );

    let t = Test::new(&body, Options::with_worker());
    let flow_id = t.ensure_copy();
    assert_eq!(t.admit(Some(ALFONSO_A)), 1);
    t.run_one(&flow_id);

    let digests = t.digests();
    assert_eq!(digests.len(), 1, "{digests:#?}");
    let digest = &digests[0];
    assert_common_digest_fields(digest);
    assert_eq!(
        digest["item"]["title"],
        "Memory keeper pj-synthetic 2026-12-13: 0 proposals, 17 changes, 0 undecided"
    );
    assert_eq!(digest["item"]["body"].as_str().unwrap(), expected);
    let rendered = digest["item"]["body"].as_str().unwrap();
    assert!(!rendered.contains("Proposals:"));
    assert!(rendered.starts_with(CALL_SHAPE));
    assert!(!rendered.contains("restore ctx_memory"));
    assert!(rendered.contains("Synthetic change note 0"));
    assert!(!rendered.contains("Synthetic routing reason"));
    assert!(rendered.contains("[new: Invented applied replacement 0:"));
    assert!(!rendered.contains("Undecided memory ids:"));
    assert!(rendered.ends_with("0 proposals, 17 changes, 0 undecided."));
    println!(
        "SYNTHETIC 0/17/0 event_body_bytes={} digest_body_bytes={} digest_item_bytes={}\nTITLE: {}\n{}",
        body.to_string().len(),
        rendered.len(),
        serde_json::to_vec(&digest["item"]).unwrap().len(),
        digest["item"]["title"].as_str().unwrap(),
        rendered
    );
}

#[test]
fn memory_keeper_list_package_quotes_nonstandard_calls_in_full() {
    for mutation in ["proposal-action", "change-ids"] {
        let mut body = if mutation == "proposal-action" {
            proposals_fixture()
        } else {
            changes_fixture()
        };
        let (item, expected_lines) = if mutation == "proposal-action" {
            body["proposals"][0]["calls"]["accept"]["action"] = json!("archive");
            let item = body["proposals"][0].clone();
            (
                item,
                vec![
                    format!(
                        "archive ctx_memory {}",
                        body["proposals"][0]["calls"]["accept"]
                    ),
                    format!(
                        "keep ctx_memory {}",
                        body["proposals"][0]["calls"]["decline"]
                    ),
                ],
            )
        } else {
            body["changes"][0]["calls"]["restore"]["ids"][1] = json!(99);
            let item = body["changes"][0].clone();
            (
                item,
                vec![format!(
                    "restore ctx_memory {}",
                    body["changes"][0]["calls"]["restore"]
                )],
            )
        };
        let t = Test::new(&body, Options::with_worker());
        let flow_id = t.ensure_copy();
        assert_eq!(t.admit(Some(ALFONSO_A)), 1);
        t.run_one(&flow_id);
        let digests = t.digests();
        assert_eq!(digests.len(), 1, "{mutation}: {digests:#?}");
        assert_digest_limits(&digests[0]);
        let rendered = digests[0]["item"]["body"].as_str().unwrap();
        for expected in expected_lines {
            assert!(
                rendered.contains(&expected),
                "{mutation}: missing {expected}\n{rendered}"
            );
        }
        assert!(
            !rendered.contains(&format!(
                " — ids {}",
                item["calls"][if mutation == "proposal-action" {
                    "accept"
                } else {
                    "restore"
                }]["ids"]
            )),
            "{mutation}: nonstandard calls were reduced to ids"
        );
    }
}

fn render_one(body: &Value) -> String {
    let t = Test::new(body, Options::with_worker());
    let flow_id = t.ensure_copy();
    assert_eq!(t.admit(Some(ALFONSO_A)), 1);
    t.run_one(&flow_id);
    let digests = t.digests();
    assert_eq!(digests.len(), 1, "{digests:#?}");
    assert_common_digest_fields(&digests[0]);
    digests[0]["item"]["body"].as_str().unwrap().to_owned()
}

#[test]
fn memory_keeper_list_package_leaves_out_the_restore_line_without_a_restore_call() {
    let mut nonstandard = change(2);
    nonstandard["calls"]["restore"]["ids"][1] = json!(99);
    let body = json!({
        "project_id": PROJECT,
        "list_date": DATE,
        "proposals": [],
        "changes": [text_change(6_100), change(1), nonstandard],
        "could_not_decide": []
    });
    assert_eq!(
        keys(&body["changes"][0]),
        BTreeSet::from([
            "confidence",
            "decision_key",
            "evidence",
            "id",
            "new_text",
            "old_text",
            "reason",
            "verdict"
        ])
    );
    // The text change gets no call line; both archived changes keep their
    // restore call, compact when standard and quoted in full otherwise.
    let expected = format!(
        "{CALL_SHAPE}\n\nApplied changes:\n\
         - 6100 shorten (93): Synthetic shorten note: invented evidence showed the memory was wordy\n\
         - 6001 restore (91): Synthetic change note 1: invented evidence justified this keeper decision — ids [6001,2]\n\
         - 6002 restore (92): Synthetic change note 2: invented evidence justified this keeper decision\n  \
         restore ctx_memory {}\n\n\
         0 proposals, 3 changes, 0 undecided.",
        body["changes"][2]["calls"]["restore"]
    );
    let rendered = render_one(&body);
    assert!(!rendered.contains("undefined"), "{rendered}");
    assert_eq!(rendered, expected);
}

#[test]
fn memory_keeper_list_package_leaves_out_missing_proposal_calls_and_details() {
    let mut accept_only = proposal(1, false);
    accept_only["calls"]
        .as_object_mut()
        .unwrap()
        .remove("decline");
    // A rewrite with no calls, keeper note, replacement text or truncation
    // marker renders only its id, verdict and confidence.
    let mut bare = proposal(3, false);
    for field in ["calls", "evidence", "new_text"] {
        bare.as_object_mut().unwrap().remove(field);
    }
    assert_eq!(bare["verdict"], "rewrite");
    let body = json!({
        "project_id": PROJECT,
        "list_date": DATE,
        "proposals": [accept_only, bare],
        "changes": [],
        "could_not_decide": []
    });
    let expected = format!(
        "{CALL_SHAPE}\n\nProposals:\n\
         - 5001 retire (51): Synthetic keeper note 1: the invented evidence supports this decision and uses extra detail\n  \
         accept ctx_memory {}\n\
         - 5003 rewrite (53)\n\n\
         2 proposals, 0 changes, 0 undecided.",
        body["proposals"][0]["calls"]["accept"]
    );
    let rendered = render_one(&body);
    assert!(!rendered.contains("undefined"), "{rendered}");
    assert_eq!(rendered, expected);
}

#[test]
fn memory_keeper_list_package_writes_nothing_without_a_body_project_id() {
    let mut body = changes_fixture();
    body.as_object_mut().unwrap().remove("project_id");
    let t = Test::new(&body, Options::with_worker());
    let flow_id = t.ensure_copy();
    assert_eq!(t.admit(Some(ALFONSO_A)), 1);
    t.run_one(&flow_id);
    assert!(t.digests().is_empty());
}

#[test]
fn memory_keeper_list_package_registration_requires_the_agent_header() {
    let t = Test::new(&changes_fixture(), Options::default());
    t.declare_event(&["event_key", "project_id"]);
    let error = t.register().unwrap_err();
    assert_eq!(error.code, "event_header_not_declared", "{error:?}");
    assert!(error.message.contains("header agent"), "{error:?}");

    t.declare_event(&["event_key", "project_id", "agent"]);
    let registration = t.register().unwrap();
    assert_eq!(registration["package"], PACKAGE);
    assert_eq!(registration["version"], 5);
    let stored = t.f.module.rt.get_package(PACKAGE, 5).unwrap();
    assert_eq!(stored["manifest"], MANIFEST);
    assert_eq!(stored["script"], SCRIPT);
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    assert!(manifest.get("params").is_none());
    assert!(manifest.get("template").is_none());
}

fn open_member(count: u64) -> Value {
    json!({
        "count": count,
        "read": {"action": "list", "category": "keeper-proposals", "content": "", "ids": []}
    })
}

/// Magic Context names the number of open proposals and the call that reads
/// them all. The digest then starts with that call and shows ten proposals,
/// even when the rest has to be shortened to fit.
#[test]
fn memory_keeper_list_package_puts_the_call_for_all_open_proposals_first() {
    let mut body = proposals_fixture();
    body["open"] = open_member(135);
    let mut first_ten = body.clone();
    first_ten["proposals"].as_array_mut().unwrap().truncate(10);
    // Ten proposals fit without losing a keeper note; only excerpts are cut.
    let excerpts = (0..=detail_keys(&first_ten, true).len())
        .find(|cut| expected_with_open(&first_ten, 135, *cut, 0).len() <= 4096)
        .unwrap();
    let rendered = render_one(&body);
    assert_eq!(rendered, expected_with_open(&first_ten, 135, excerpts, 0));
    assert!(rendered.starts_with(
        "135 proposals are open in all. Read them with their texts: ctx_memory {\"action\":\"list\","
    ));
    assert!(rendered.ends_with("10 of 135 open proposals shown, 4 changes, 3 undecided."));
}

fn expected_with_open(body: &Value, count: u64, excerpts: usize, notes: usize) -> String {
    let rest = expected_body(body, excerpts, notes);
    let shown = body["proposals"].as_array().unwrap().len();
    let rest = rest.replace(
        &format!("{shown} proposals, "),
        &format!("{shown} of {count} open proposals shown, "),
    );
    format!(
        "{count} proposals are open in all. Read them with their texts: ctx_memory {}. Answer a page, then call it again until none is left.\n\n{rest}",
        r#"{"action":"list","category":"keeper-proposals","content":"","ids":[]}"#
    )
}

/// The digest prints the call for the agent to run, so a member in any other
/// form is ignored and the list looks as it does without one.
#[test]
fn memory_keeper_list_package_ignores_an_open_member_in_another_form() {
    let body = json!({
        "project_id": PROJECT,
        "list_date": DATE,
        "proposals": (0..12).map(|index| proposal(index, true)).collect::<Vec<_>>(),
        "changes": [],
        "could_not_decide": []
    });
    let today = render_one(&body);
    assert!(today.ends_with("12 proposals, 0 changes, 0 undecided."));
    let mut other_action = open_member(135);
    other_action["read"]["action"] = json!("accept");
    let mut extra_argument = open_member(135);
    extra_argument["read"]["level"] = json!("global");
    let mut with_ids = open_member(135);
    with_ids["read"]["ids"] = json!([5000, 1]);
    for open in [
        other_action,
        extra_argument,
        with_ids,
        open_member(0),
        // Fewer than the listed proposals can't be the number of all.
        open_member(11),
        json!({"count": 135}),
        json!(null),
    ] {
        let mut changed = body.clone();
        changed["open"] = open.clone();
        assert_eq!(render_one(&changed), today, "{open}");
    }
}

/// Magic Context's recorded bodies: a list with more open proposals than it
/// has room for, and one where nothing waits.
#[test]
fn memory_keeper_list_package_reads_magic_contexts_open_samples() {
    let more = include_str!("../../../test-vectors/daily-list-open-v1/more-open-than-listed.json");
    let none = include_str!("../../../test-vectors/daily-list-open-v1/none-open.json");
    let sums = include_str!("../../../test-vectors/daily-list-open-v1/SHA256SUMS");
    for (name, text) in [
        ("more-open-than-listed.json", more),
        ("none-open.json", none),
    ] {
        assert!(
            sums.contains(&format!("{}  {name}", sha256(text))),
            "{name} differs from its recorded checksum"
        );
    }
    let render = |text: &str| {
        let body: Value = serde_json::from_str(text).unwrap();
        let t = Test::new(&body, Options::with_worker());
        let flow_id = t.ensure_copy();
        assert_eq!(t.admit(Some(ALFONSO_A)), 1);
        t.run_one(&flow_id);
        let digests = t.digests();
        assert_eq!(digests.len(), 1, "{digests:#?}");
        assert_digest_limits(&digests[0]);
        digests[0]["item"]["body"].as_str().unwrap().to_owned()
    };

    let rendered = render(more);
    assert!(
        rendered.starts_with("100 proposals are open in all. "),
        "{rendered}"
    );
    let shown: Vec<_> = rendered.lines().filter(|l| l.starts_with("- ")).collect();
    assert_eq!(shown.len(), 10, "{rendered}");
    assert_eq!(
        shown[0],
        "- 1001 rewrite (86): The workflow now runs every fixture itself, so the manual checklist in this rule is out of date. — ids [1001,1]"
    );
    assert!(
        rendered.ends_with("10 of 100 open proposals shown, 0 changes, 0 undecided."),
        "{rendered}"
    );

    let rendered = render(none);
    assert!(rendered.starts_with(CALL_SHAPE), "{rendered}");
    assert!(
        rendered.contains("- 6 merge (97): Both say the same. — ids [6,27]"),
        "{rendered}"
    );
    assert!(rendered.contains("Undecided memory ids: 9"), "{rendered}");
}
