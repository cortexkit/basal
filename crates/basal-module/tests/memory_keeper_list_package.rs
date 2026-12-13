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
                    transport: Arc::new(basal_module::unconfigured::UnconfiguredTransport),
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
                json!({"package": PACKAGE, "version": 1, "agent_id": ALFONSO_A, "generation": 1}),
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

fn expected_block(item: &Value, kind: &str, notes: bool, excerpts: bool) -> String {
    let mut first = format!(
        "- {} {}, confidence {}",
        item["id"],
        item["verdict"].as_str().unwrap(),
        item["confidence"]
    );
    let mut extra = Vec::new();
    if let Some(truncated) = item.get("truncated").and_then(Value::as_str) {
        extra.push(format!("  {}", clipped(truncated)));
    } else {
        if notes {
            let note = clipped(item["evidence"]["note"].as_str().unwrap_or_default());
            if !note.is_empty() {
                first.push_str(&format!(" — {note}"));
            }
        }
        if excerpts
            && item["verdict"] == "rewrite"
            && let Some(replacement) = item["new_text"].as_str()
        {
            let replacement = clipped(replacement);
            if !replacement.is_empty() {
                extra.push(format!("  new: {replacement}"));
            }
        }
    }
    let calls = match kind {
        "proposal" => vec![
            format!("  accept ctx_memory {}", item["calls"]["accept"]),
            format!("  keep ctx_memory {}", item["calls"]["decline"]),
        ],
        "change" => vec![format!("  restore ctx_memory {}", item["calls"]["restore"])],
        _ => unreachable!(),
    };
    std::iter::once(first)
        .chain(extra)
        .chain(calls)
        .collect::<Vec<_>>()
        .join("\n")
}

fn expected_body(body: &Value, notes: bool, excerpts: bool) -> String {
    let proposals = body["proposals"].as_array().unwrap();
    let changes = body["changes"].as_array().unwrap();
    let undecided = body["could_not_decide"].as_array().unwrap();
    let mut sections = Vec::new();
    if !proposals.is_empty() {
        sections.push(format!(
            "Proposals:\n{}",
            proposals
                .iter()
                .map(|item| expected_block(item, "proposal", notes, excerpts))
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    if !changes.is_empty() {
        sections.push(format!(
            "Applied changes:\n{}",
            changes
                .iter()
                .map(|item| expected_block(item, "change", notes, excerpts))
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
    sections.push(format!(
        "{} proposals, {} changes, {} undecided.",
        proposals.len(),
        changes.len(),
        undecided.len()
    ));
    sections.join("\n\n")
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
    let detailed = expected_body(&body, true, true);
    let notes_only = expected_body(&body, true, false);
    let excerpts_only = expected_body(&body, false, true);
    let minimal = expected_body(&body, false, false);
    assert!(
        detailed.len() > 4096,
        "fixture must exercise detail trimming"
    );
    assert!(notes_only.len() > 4096, "notes alone must not fit");
    assert!(excerpts_only.len() > 4096, "excerpts alone must not fit");
    assert!(
        minimal.len() <= 4096,
        "all calls must fit without optional detail"
    );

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
    assert_eq!(digest["item"]["body"].as_str().unwrap(), minimal);
    let rendered = digest["item"]["body"].as_str().unwrap();
    assert!(rendered.contains("See ctx_memory get for memory 5016"));
    assert!(!rendered.contains("Synthetic keeper note"));
    assert!(!rendered.contains("confidence below 90"));
    assert!(!rendered.contains("  new: "));
    assert!(rendered.ends_with("17 proposals, 4 changes, 3 undecided."));
    println!(
        "SYNTHETIC 17/4/3 event_body_bytes={} digest_body_bytes={} digest_item_bytes={}\nTITLE: {}\n{}",
        body.to_string().len(),
        rendered.len(),
        serde_json::to_vec(&digest["item"]).unwrap().len(),
        digest["item"]["title"].as_str().unwrap(),
        rendered
    );
}

#[test]
fn memory_keeper_list_package_renders_empty_proposals_and_applied_changes() {
    let body = changes_fixture();
    assert_fixture_shape(&body, 0, 17, 0);
    let expected = expected_body(&body, true, true);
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
    assert!(rendered.contains("Synthetic change note 0"));
    assert!(!rendered.contains("Synthetic routing reason"));
    assert!(rendered.contains("  new: Invented applied replacement 0:"));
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
    assert_eq!(registration["version"], 1);
    let stored = t.f.module.rt.get_package(PACKAGE, 1).unwrap();
    assert_eq!(stored["manifest"], MANIFEST);
    assert_eq!(stored["script"], SCRIPT);
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    assert!(manifest.get("params").is_none());
    assert!(manifest.get("template").is_none());
}
