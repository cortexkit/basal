mod common;

use std::collections::BTreeMap;
use std::path::Path;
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

const PACKAGE: &str = "cortexkit--flow-docs-proposals";
const VERSION: u32 = 3;
const MANIFEST: &str = include_str!("../../../packages/flow-docs-proposals/manifest.json");
const SCRIPT: &str = include_str!("../../../packages/flow-docs-proposals/flow.js");
const ALFONSO_A: &str = "agent_47120287c700722b";
const ALFONSO_B: &str = "agent_d1e7002e2c9b9f43";

fn sample(name: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/mc-docs-proposal-samples-v1")
        .join(name);
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

struct DocsHost {
    mock: MockHost,
    events: Value,
    state: Value,
    requests: Mutex<Vec<Value>>,
}

impl Host for DocsHost {
    fn supports_core_capability(&self, capability: &str) -> bool {
        capability == basal_host::core_host::FLOW_DIGEST_REPLACE_KEY_V1
    }

    fn classify(&self, kind: &CallKind) -> CallClass {
        self.mock.classify(kind)
    }

    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        let CallKind::Op { module, op } = &request.kind else {
            return self.mock.dispatch(request);
        };
        assert_eq!(module, "magic-context");
        let sample = match op.as_str() {
            "events_get" => &self.events,
            "docs_proposals.state" => &self.state,
            _ => panic!("unexpected docs-proposal operation: {request:?}"),
        };
        let args: Value = serde_json::from_str(request.args.as_str()).unwrap();
        let actual = json!({"method":op,"params":args});
        assert_eq!(actual, sample["request"]);
        self.requests.lock().unwrap().push(actual);
        Ok(Dispatched::Completed(HostOutcome::fulfilled(
            JsonText::new(sample["response"]["result"].to_string()).unwrap(),
        )))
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
    host: Arc<DocsHost>,
    catalog: Arc<MockCatalog>,
    consent: Arc<MockConsent>,
}

impl Test {
    fn new(state: &str, options: Options) -> Self {
        Self::with_events(state, sample(&format!("events-get-{state}.json")), options)
    }

    fn with_events(state: &str, events: Value, options: Options) -> Self {
        let host = Arc::new(DocsHost {
            mock: MockHost::default(),
            events,
            state: sample(&format!("state-{state}.json")),
            requests: Mutex::new(Vec::new()),
        });
        let catalog = Arc::new(MockCatalog::standard());
        catalog.add_named_agent(ALFONSO_A, "Alfonso A");
        catalog.add_named_agent(ALFONSO_B, "Alfonso B");
        catalog.set_flow_capable("magic-context", true);
        for op in ["events_get", "docs_proposals.state"] {
            catalog.set_op(
                "magic-context",
                op,
                OpDecl {
                    kind: Some(OpKind::Query),
                    cause_echo: false,
                    shell_capable: false,
                },
            );
        }
        let consent = Arc::new(MockConsent::new());
        let f = fixture(
            "docs-proposals-package",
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
        let t = Self {
            f,
            host,
            catalog,
            consent,
        };
        t.declare_event(&["event_key", "project_id", "agent"]);
        t
    }

    fn declare_event(&self, headers: &[&str]) {
        self.catalog.set_event(
            "magic-context",
            "docs_proposal",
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
            json!({"manifest":MANIFEST, "script":SCRIPT}),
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
                json!({"package":PACKAGE, "version":VERSION, "agent_id":ALFONSO_A, "generation":1}),
            )
            .unwrap()["flow_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn admit(&self, agent: Option<&str>) -> usize {
        let notice = sample("notice.json");
        let mut headers: BTreeMap<String, String> =
            serde_json::from_value(notice["headers"].clone()).unwrap();
        if let Some(agent) = agent {
            headers.insert("agent".into(), agent.into());
        }
        let digest = &self.host.events["response"]["result"]["digest"];
        headers.insert("Ck-Content-Digest".into(), digest.as_str().unwrap().into());
        let now = self.f.clock.now_ms();
        self.host.mock.set_clock(now as f64);
        self.f
            .module
            .rt
            .admit_events(&[Notice {
                published_at_ms: now,
                subject: notice["subject"].as_str().unwrap().to_owned(),
                event_key: headers["event_key"].clone(),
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
        assert_eq!(
            *self.host.requests.lock().unwrap(),
            [
                self.host.events["request"].clone(),
                self.host.state["request"].clone()
            ]
        );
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

#[test]
fn docs_proposals_package_registers_when_catalog_declares_agent_header() {
    let t = Test::new("pending", Options::default());
    t.declare_event(&["event_key", "project_id"]);
    let error = t.register().unwrap_err();
    assert_eq!(error.code, "event_header_not_declared", "{error:?}");
    assert!(error.message.contains("header agent"), "{error:?}");

    t.declare_event(&["event_key", "project_id", "agent"]);
    let registration = t.register().unwrap();
    assert_eq!(registration["package"], PACKAGE);
    assert_eq!(registration["version"], VERSION);
    let stored = t.f.module.rt.get_package(PACKAGE, VERSION).unwrap();
    assert_eq!(stored["manifest"], MANIFEST);
    assert_eq!(stored["script"], SCRIPT);
}

#[test]
fn docs_proposals_package_wakes_only_addressed_alfonso_with_digest() {
    let t = Test::new("pending", Options::with_worker());
    let flow_id = t.ensure_copy();

    for agent in [Some(ALFONSO_B), None] {
        assert_eq!(t.admit(agent), 0, "agent header {agent:?}");
        assert!(t.f.module.rt.startable().unwrap().is_empty());
    }
    assert!(t.host.requests.lock().unwrap().is_empty());
    assert!(t.digests().is_empty());

    assert_eq!(t.admit(Some(ALFONSO_A)), 1);
    t.run_one(&flow_id);
    let digests = t.digests();
    assert_eq!(digests.len(), 1, "{digests:#?}");
    let digest = &digests[0];
    assert_eq!(digest["agent"], ALFONSO_A);
    assert_eq!(digest["action"], "wake");
    assert_eq!(digest["replace_key"], "docs-proposal:pj-docs");
    assert_eq!(
        digest["item"],
        json!({
            "title":"Docs proposal for pj-docs: 1 change in ARCHITECTURE.md",
            "body":concat!(
                "ARCHITECTURE.md: 1 change\n- replace ## Core — src/parser.rs moved to src/parse/.\n",
                "Read .cortexkit/magic-context/docs-update-proposals/1.md, then apply the changes you agree with by editing ARCHITECTURE.md and STRUCTURE.md. ",
                "Magic Context marks the proposal applied when the files match; the person can dismiss it in Alfonso Desktop."
            ),
            "data":{"proposal_id":1,"project_id":"pj-docs","file":".cortexkit/magic-context/docs-update-proposals/1.md"}
        })
    );
}

/// A proposal whose change list needs more bytes than a digest body may have,
/// in characters that take several bytes each.
fn with_long_changes(events: &mut Value) {
    let mut body: Value =
        serde_json::from_str(events["response"]["result"]["body"].as_str().unwrap()).unwrap();
    let changes: Vec<Value> = (0..12)
        .map(|n| json!({"action":"replace","heading":format!("## \u{1f980} {n}"),"reason":"\u{1f980}".repeat(100)}))
        .collect();
    body["documents"][0]["changes"] = json!(changes);
    let body = body.to_string();
    events["response"]["result"]["digest"] =
        json!(format!("{:x}", Sha256::digest(body.as_bytes())));
    events["response"]["result"]["body"] = json!(body);
}

/// The list is cut between characters, and the instruction stays whole.
fn assert_cut_by_bytes(text: &str) {
    assert!((4093..=4096).contains(&text.len()), "{} bytes", text.len());
    let (list, instruction) = text.rsplit_once('\n').unwrap();
    assert!(list.starts_with("ARCHITECTURE.md: 12 changes\n- replace ## \u{1f980} 0"));
    assert!(list.ends_with("\u{1f980}…"), "{list}");
    assert!(instruction.starts_with("Read .cortexkit/"));
    assert!(instruction.ends_with("in Alfonso Desktop."));
}

#[test]
fn docs_proposals_package_cuts_a_long_proposal_by_bytes_and_still_delivers_it() {
    let mut events = sample("events-get-pending.json");
    with_long_changes(&mut events);
    let t = Test::with_events("pending", events, Options::with_worker());
    let flow_id = t.ensure_copy();
    assert_eq!(t.admit(Some(ALFONSO_A)), 1);
    t.run_one(&flow_id);
    let digests = t.digests();
    assert_eq!(digests.len(), 1, "{digests:#?}");
    assert_cut_by_bytes(digests[0]["item"]["body"].as_str().unwrap());
}

#[test]
fn docs_proposals_package_skips_non_pending_proposals() {
    for state in ["stale", "applied", "dismissed"] {
        let t = Test::new(state, Options::with_worker());
        let flow_id = t.ensure_copy();
        assert_eq!(t.admit(Some(ALFONSO_A)), 1, "{state}");
        t.run_one(&flow_id);
        assert!(t.digests().is_empty(), "{state}");
    }
}
