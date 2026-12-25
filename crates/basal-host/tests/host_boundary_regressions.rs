use basal_host::core_consent::CoreConsent;
use basal_host::routing::ModuleOpsHost;
use basal_host::subc_catalog::{CORE, SubcCatalog};
use basal_host::transport::{Transport, WireError};
use basal_host::{
    CallRequest, Consent, DecisionAnswer, DecisionEvent, DecisionPath, DecisionSink, Host,
    SinkError,
};
use basal_proto::{CallKind, JsonText};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Wire {
    catalogs: Mutex<VecDeque<Result<Value, WireError>>>,
    pages: Mutex<VecDeque<Value>>,
    agents: Mutex<VecDeque<Value>>,
    calls: Mutex<Vec<String>>,
    modules: Mutex<Vec<String>>,
}
impl Transport for Wire {
    fn catalog(&self) -> Result<Value, WireError> {
        self.calls.lock().unwrap().push("catalog".into());
        self.catalogs
            .lock()
            .unwrap()
            .pop_front()
            .expect("catalog response")
    }
    fn management(&self, module: &str, op: &str, _: Value) -> Result<Value, WireError> {
        self.calls.lock().unwrap().push(op.into());
        self.modules.lock().unwrap().push(module.into());
        Ok(match op {
            "consent.answers" => self.pages.lock().unwrap().pop_front().unwrap(),
            "agent.list" => self.agents.lock().unwrap().pop_front().unwrap(),
            "consent.ack" => json!({"ok":true}),
            "echo" | "board.read" => json!({"done":true}),
            _ => panic!("unexpected operation {op}"),
        })
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unexpected tool")
    }
}
fn catalog(module: &str, op: &str) -> Value {
    json!({"modules":[{"module_id":module,"capabilities":{"provides":["flow-scopes/v1"]},
        "roles":[{"role":"management_surface","operations":[{"name":op,"kind":"query"}],
        "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}]}]})
}
fn request(module: &str, op: &str) -> CallRequest {
    CallRequest {
        flow_version: None,
        flow_id: "flow".into(),
        run_id: "run".into(),
        position: 0,
        kind: CallKind::Op {
            module: module.into(),
            op: op.into(),
        },
        args: JsonText::new("{}").unwrap(),
        idempotency_key: "key".into(),
        attempt: 1,
    }
}
#[test]
fn transient_classification_failure_does_not_finalize_a_query() {
    let wire = Arc::new(Wire::default());
    wire.catalogs.lock().unwrap().extend([
        Err(WireError::Unknown("offline".into())),
        Ok(catalog("mock", "echo")),
    ]);
    let host = ModuleOpsHost::new(wire.clone(), Arc::new(SubcCatalog::new(wire)));
    let request = request("mock", "echo");
    let class = host.classify(&request.kind);
    assert_ne!(
        class,
        basal_host::CallClass::Query,
        "a guess is the strict one"
    );
    assert!(
        matches!(host.dispatch_classified(&request, class), Ok(basal_host::Dispatched::Completed(outcome)) if outcome.settlement == basal_proto::Settlement::Fulfilled)
    );
}
#[test]
fn the_class_of_an_operation_is_known_only_with_a_readable_catalog() {
    let wire = Arc::new(Wire::default());
    wire.catalogs.lock().unwrap().extend([
        Err(WireError::Unknown("offline".into())),
        Ok(catalog("mock", "echo")),
    ]);
    let host = ModuleOpsHost::new(wire.clone(), Arc::new(SubcCatalog::new(wire)));
    let kind = request("mock", "echo").kind;
    assert_eq!(host.known_class(&kind), None);
    assert_eq!(host.known_class(&kind), Some(basal_host::CallClass::Query));
}
#[test]
fn catalog_unavailability_does_not_become_a_final_core_scope_refusal() {
    let wire = Arc::new(Wire::default());
    wire.catalogs.lock().unwrap().extend([
        Err(WireError::Unknown("offline".into())),
        Ok(catalog(CORE, "board.read")),
    ]);
    let host = ModuleOpsHost::new(wire.clone(), Arc::new(SubcCatalog::new(wire)));
    let result = host.dispatch(&request(CORE, "board.read"));
    assert!(
        matches!(
            result,
            Err(basal_host::TransportError::Unavailable {
                sent: basal_host::Sent::Never,
                ..
            })
        ),
        "{result:?}"
    );
}
#[test]
fn temporarily_absent_module_is_retryable() {
    let wire = Arc::new(Wire::default());
    wire.catalogs
        .lock()
        .unwrap()
        .push_back(Ok(json!({"modules":[]})));
    let host = ModuleOpsHost::new(wire.clone(), Arc::new(SubcCatalog::new(wire)));
    let result = host.dispatch(&request("mock", "echo"));
    assert!(
        matches!(
            result,
            Err(basal_host::TransportError::Unavailable {
                sent: basal_host::Sent::Never,
                ..
            })
        ),
        "{result:?}"
    );
}

#[test]
fn core_dispatch_reads_scope_capability_and_op_from_one_snapshot() {
    let wire = Arc::new(Wire::default());
    wire.catalogs
        .lock()
        .unwrap()
        .extend((0..3).map(|_| Ok(catalog(CORE, "board.read"))));
    let host = ModuleOpsHost::new(wire.clone(), Arc::new(SubcCatalog::new(wire.clone())));
    let request = request(CORE, "board.read");
    let class = host.classify(&request.kind);
    host.dispatch_classified(&request, class).unwrap();
    assert_eq!(
        wire.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|op| *op == "catalog")
            .count(),
        2,
        "one classification snapshot plus one fresh dispatch snapshot"
    );
}

#[test]
fn core_dispatch_does_not_fall_back_to_prefrontal_core() {
    let wire = Arc::new(Wire::default());
    wire.catalogs
        .lock()
        .unwrap()
        .extend((0..2).map(|_| Ok(catalog("prefrontal-core", "board.read"))));
    let host = ModuleOpsHost::new(wire.clone(), Arc::new(SubcCatalog::new(wire.clone())));
    let request = request(CORE, "board.read");
    let class = host.classify(&request.kind);
    let error = host.dispatch_classified(&request, class).unwrap_err();
    assert!(format!("{error:?}").contains("provider_not_catalogued"));
    assert!(wire.modules.lock().unwrap().is_empty());
    assert_eq!(*wire.calls.lock().unwrap(), ["catalog", "catalog"]);
}
#[derive(Default)]
struct Sink {
    answers: Mutex<Vec<DecisionAnswer>>,
    pages: Mutex<Vec<(i64, Option<String>)>>,
}
fn cingulate() -> DecisionPath {
    DecisionPath::Consent("cingulate".into())
}
impl DecisionSink for Sink {
    fn decision_paths(&self) -> Result<Vec<DecisionPath>, SinkError> {
        Ok(vec![cingulate()])
    }
    fn has_open_cards_on(&self, _: &DecisionPath) -> Result<bool, SinkError> {
        Ok(true)
    }
    fn save_answer_page(
        &self,
        path: &DecisionPath,
        cursor: i64,
        finding: Option<&str>,
    ) -> Result<(), SinkError> {
        assert_eq!(*path, cingulate());
        self.pages
            .lock()
            .unwrap()
            .push((cursor, finding.map(str::to_owned)));
        Ok(())
    }
    fn decide(&self, _: &DecisionEvent) -> Result<(), SinkError> {
        panic!("install decisions must not arrive on the answer feed")
    }
    fn answer_on(&self, path: &DecisionPath, answer: &DecisionAnswer) -> Result<(), SinkError> {
        assert_eq!(*path, cingulate());
        self.answers.lock().unwrap().push(answer.clone());
        Ok(())
    }
}
#[test]
fn bad_answer_is_reported_and_acked_alongside_later_valid_decisions() {
    let wire = Arc::new(Wire::default());
    wire.pages.lock().unwrap().push_back(json!({"cursor":2,"records":[
        {"state":"unknown","flow_decision":{}},
        {"elicitation_id":"el-valid","state":"answered","answered_choice_id":"reenable","flow_decision":{"decision":"reenable","flow_id":"flow","version":1}}
    ]}));
    let sink = Arc::new(Sink::default());
    let consent = CoreConsent::new(wire.clone());
    consent.attach(sink.clone());
    consent.poll_once().unwrap();
    assert_eq!(sink.answers.lock().unwrap().len(), 1);
    assert_eq!(
        *sink.pages.lock().unwrap(),
        [(2, Some("undecodable_decision_answer".into()))]
    );
    assert_eq!(
        *wire.calls.lock().unwrap(),
        ["consent.answers", "consent.ack"]
    );
}
#[test]
fn stable_agent_id_wins_over_a_display_name_even_on_a_later_page() {
    let wire = Arc::new(Wire::default());
    wire.agents.lock().unwrap().extend([
        json!({"agents":[{"agent_id":"other","name":"agent-1"}],"next_cursor":"next"}),
        json!({"agents":[{"agent_id":"agent-1","name":"A"}]}),
    ]);
    assert_eq!(
        SubcCatalog::new(wire).resolve_agent("agent-1").unwrap(),
        Some("agent-1".into())
    );
}
#[test]
fn production_random_is_not_the_same_first_draw_after_restart() {
    if std::env::var_os("BASAL_ENTROPY_CHILD").is_some() {
        let host = basal_host::core_host::CoreHost::new(Arc::new(Wire::default()));
        let sample = host.random();
        assert!((0.0..1.0).contains(&sample));
        println!("ENTROPY_BITS={}", sample.to_bits());
        return;
    }
    let draw = || {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "production_random_is_not_the_same_first_draw_after_restart",
                "--nocapture",
            ])
            .env("BASAL_ENTROPY_CHILD", "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        // With --nocapture, libtest may print its test-name prefix on the same
        // line as the draw. Locate the marker rather than requiring a new line.
        let stdout = String::from_utf8(output.stdout).unwrap();
        stdout
            .lines()
            .find_map(|line| {
                line.split_once("ENTROPY_BITS=")
                    .and_then(|(_, bits)| bits.parse::<u64>().ok())
            })
            .unwrap_or_else(|| {
                panic!("child draw missing from successful child output: {stdout:?}")
            })
    };
    assert_ne!(
        draw(),
        draw(),
        "fresh processes repeated their first production random sample"
    );
}
