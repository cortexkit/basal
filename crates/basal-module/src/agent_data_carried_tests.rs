use super::*;

/// A committed waiting row whose state can change between receiver steps.
pub(super) struct WaitingPeer {
    agent: &'static str,
    reply: Mutex<Result<Value, WireError>>,
    calls: Mutex<usize>,
}

impl WaitingPeer {
    pub(super) fn at(cut: &str) -> Arc<Self> {
        Self::for_agent(AGENT, cut)
    }

    fn for_agent(agent: &'static str, cut: &str) -> Arc<Self> {
        Arc::new(Self {
            agent,
            reply: Mutex::new(Ok(
                json!({"agent_id": agent, "waiting": true, "cut_id": cut}),
            )),
            calls: Mutex::new(0),
        })
    }

    fn answer(&self, reply: Result<Value, WireError>) {
        *self.reply.lock().unwrap() = reply;
    }
}

impl Transport for WaitingPeer {
    fn catalog(&self) -> Result<Value, WireError> {
        crate::unconfigured::UnconfiguredTransport.catalog()
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert_eq!((module, op), ("entorhinal", WAITING_FOR));
        assert_eq!(params, json!({"agent_id": self.agent}));
        basal_core::test_support::assert_not_in_store_write();
        *self.calls.lock().unwrap() += 1;
        self.reply.lock().unwrap().clone()
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        self.catalog()
    }
}

pub(super) fn params(kind: &str, cut: &str, item: &Value) -> Value {
    json!({
        "refs":[{"ref_kind":REF_KIND,"ref":AGENT}], "cutId":cut,
        "carried":{"kind":kind,"agent_id":AGENT,"streams":[{
            "sessionRef":item["sessionRef"], "floor":0,
            "end":item["endOffset"], "digest":item["digest"]
        }]}
    })
}

fn stream(door: &Arc<FakeDoor>) -> Value {
    let source = Computer::new("carried-source", door);
    source.flow("f-carried");
    source.sample("source", "agent_data.prepare", CUT).unwrap()["items"][0].clone()
}

#[test]
fn carried_late_rechecks_authority_and_replays_committed_replies() {
    let door = FakeDoor::new();
    let item = stream(&door);
    let waiting = WaitingPeer::at(CUT);
    let receiver = Computer::with_transport("late-check", &door, waiting.clone());
    let params = params("late", BACK, &item);
    let import = || receiver.call(Op::Import.method(), params.clone());
    let activate = |params| receiver.call(Op::Activate.method(), params);

    assert_eq!(code(import()), RefusalCode::NotWaiting);
    waiting.answer(Ok(json!({"agent_id":AGENT,"waiting":true})));
    assert_eq!(code(import()), RefusalCode::Unavailable);
    waiting.answer(Ok(json!({"agent_id":AGENT,"waiting":true,"cut_id":BACK})));
    let first = import().unwrap();
    assert_eq!(first["items"][0]["sessionRef"], item["sessionRef"]);
    assert!(receiver.sql("SELECT flow_id FROM flows").is_empty());
    let mut changed = params.clone();
    changed["carried"]["streams"][0]["end"] = json!(1);
    assert_eq!(
        code(receiver.call(Op::Import.method(), changed.clone())),
        RefusalCode::IdReused
    );
    assert_eq!(code(activate(changed.clone())), RefusalCode::CarriedChanged);
    let mut omitted = params.clone();
    omitted.as_object_mut().unwrap().remove("carried");
    assert_eq!(code(activate(omitted)), RefusalCode::CarriedChanged);

    waiting.answer(Err(WireError::TimedOut("test peer did not answer".into())));
    assert_eq!(code(activate(params.clone())), RefusalCode::Unavailable);
    waiting.answer(Ok(json!({"agent_id":AGENT,"waiting":false})));
    assert_eq!(code(activate(params.clone())), RefusalCode::NotWaiting);
    assert!(receiver.sql("SELECT flow_id FROM flows").is_empty());
    waiting.answer(Ok(json!({"agent_id":AGENT,"waiting":true,"cut_id":BACK})));
    assert_eq!(activate(params.clone()).unwrap(), json!({}));
    assert_eq!(
        receiver.sql("SELECT state||':'||disabled_by FROM flows"),
        ["disabled:move"]
    );

    waiting.answer(Ok(json!({"agent_id":AGENT,"waiting":false})));
    let checks = *waiting.calls.lock().unwrap();
    assert_eq!(import().unwrap(), first);
    assert_eq!(activate(params).unwrap(), json!({}));
    assert_eq!(code(activate(changed)), RefusalCode::CarriedChanged);
    assert_eq!(*waiting.calls.lock().unwrap(), checks);
}

#[test]
fn carried_waiting_refuses_source_even_without_an_answer() {
    let door = FakeDoor::new();
    let waiting = WaitingPeer::at(CUT);
    let computer = Computer::with_transport("waiting-operations", &door, waiting.clone());
    for reply in [
        Ok(json!({"agent_id":AGENT,"waiting":true,"cut_id":CUT})),
        Err(WireError::TimedOut("test peer did not answer".into())),
        Ok(json!({"agent_id":"another-agent","waiting":false})),
    ] {
        waiting.answer(reply);
        for op in [Op::Prepare, Op::Export] {
            let result = computer.sample("source", op.method(), BACK);
            assert_eq!(code(result), RefusalCode::AgentDataWaiting);
        }
    }
    assert_eq!(*waiting.calls.lock().unwrap(), 6);
    assert!(door.calls().is_empty());
    assert!(computer.sql("SELECT flow_id FROM flows").is_empty());
    assert!(computer.sql("SELECT kind FROM agent_move_holds").is_empty());
}

fn assert_creation_refused(computer: &Computer, agent: &str, expected: &str, message: &str) {
    for (method, caller, params) in [
        (
            "flow.instance.ensure",
            Caller::Core,
            json!({"package":"p","version":1,"agent_id":agent,"generation":1}),
        ),
        (
            "flow.instance.ensure",
            Caller::Core,
            json!({"package":"catalog-p","agent_id":agent,"generation":1}),
        ),
        (
            "flow.instantiate",
            Caller::Agent {
                agent_id: agent.into(),
                scope_ref: "scope-1".into(),
                scope_kind: subc_protocol::scope::ScopeKind::Head,
            },
            json!({"template":"t","version":1,"params":{},"expires_in":"1h"}),
        ),
    ] {
        let error = computer.module.handle(&caller, method, params).unwrap_err();
        assert_eq!(error.code, expected, "{method}");
        assert!(
            error.message.contains(message),
            "{method}: {}",
            error.message
        );
        assert_eq!(
            error.detail,
            Some(json!({"agent_id":agent,"retryable":true}))
        );
    }
    assert!(computer.sql("SELECT flow_id FROM flows").is_empty());
}

#[test]
fn carried_instance_creation_refuses_confirmed_waiting_data() {
    let door = FakeDoor::new();
    let computer = Computer::with_transport("confirmed-waiting", &door, WaitingPeer::at(CUT));
    assert_creation_refused(
        &computer,
        AGENT,
        "agent_data_waiting",
        "not available here yet",
    );
}

#[test]
fn carried_instance_creation_refuses_unavailable_waiting_status() {
    use basal_host::test_support::logs::CapturedLogs;

    const OFFLINE: &str = "agent_0000000000000051";
    const MALFORMED: &str = "agent_0000000000000052";
    let door = FakeDoor::new();
    let logs = CapturedLogs::new();
    for (agent, reply, cause) in [
        (
            OFFLINE,
            Err(WireError::Refused {
                code: "fixture_busy".into(),
                message: "fixture peer refusal text".into(),
            }),
            "fixture_busy",
        ),
        (
            MALFORMED,
            Ok(json!({"agent_id":MALFORMED,"waiting":true})),
            "invalid_waiting_status",
        ),
    ] {
        let waiting = WaitingPeer::for_agent(agent, CUT);
        waiting.answer(reply);
        for tag in ["unavailable-waiting", "unavailable-waiting-reopened"] {
            let computer = Computer::with_transport(tag, &door, waiting.clone());
            assert_creation_refused(
                &computer,
                agent,
                "agent_data_check_unavailable",
                "could not ask Agents and Projects",
            );
        }
        let events = logs.0.lock().unwrap();
        let warnings: Vec<_> = events
            .iter()
            .filter(|(level, fields)| {
                *level == tracing::Level::WARN && fields.contains(&format!("agent={agent:?}"))
            })
            .collect();
        assert_eq!(
            warnings.len(),
            1,
            "expected one warning for {agent}: {warnings:?}"
        );
        assert!(warnings[0].1.contains(&format!("cause={cause:?}")));
        assert!(!warnings[0].1.contains("fixture peer refusal text"));
    }
}

#[test]
fn carried_late_uses_the_normal_clash_checks() {
    let door = FakeDoor::new();
    let item = stream(&door);
    let waiting = WaitingPeer::at(BACK);
    let receiver = Computer::with_transport("late-clash", &door, waiting);
    let params = params("late", BACK, &item);
    // Local flows that stored data: never-used ones would be replaced, not
    // refused, because nothing in them could be lost.
    let used = "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('f-local','k','1',1,1)";
    receiver.flow("f-local");
    receiver.exec(used);
    assert_eq!(
        code(receiver.call(Op::Import.method(), params.clone())),
        RefusalCode::LocalAdvanced
    );
    assert_eq!(
        receiver.sql("SELECT flow_id||':'||state FROM flows"),
        ["f-local:enabled"]
    );

    let receiver =
        Computer::with_transport("late-clash-after-staging", &door, WaitingPeer::at(BACK));
    receiver.call(Op::Import.method(), params.clone()).unwrap();
    receiver.flow("f-local");
    receiver.exec(used);
    assert_eq!(
        code(receiver.call(Op::Activate.method(), params.clone())),
        RefusalCode::LocalAdvanced
    );
    assert_eq!(
        receiver.sql("SELECT flow_id||':'||state FROM flows"),
        ["f-local:enabled"]
    );

    let receiver = Computer::with_transport("late-flow-id-collision", &door, WaitingPeer::at(BACK));
    receiver.flow("f-carried");
    receiver.exec("UPDATE flows SET owner='other-agent' WHERE flow_id='f-carried'");
    let error = receiver.call(Op::Import.method(), params).unwrap_err();
    assert_eq!(error.code, RefusalCode::LocalAdvanced);
    assert_eq!(
        error.message,
        "The destination already has an automation with the same ID (f-carried). It belongs to other-agent."
    );
    assert_eq!(
        receiver.sql("SELECT owner||':'||state FROM flows"),
        ["other-agent:enabled"]
    );
}

#[test]
fn carried_requires_a_verified_descriptor_but_allows_no_item() {
    let door = FakeDoor::new();
    let item = stream(&door);
    let receiver = Computer::new("carried-invalid", &door);
    let params = params("move", BACK, &item);
    let request = |op: Op, params: &Value| receiver.call(op.method(), params.clone());
    for (field, value, reason) in [
        ("sessionRef", json!("0".repeat(32)), "offset_out_of_range"),
        (
            "end",
            json!(item["endOffset"].as_u64().unwrap() + 1),
            "offset_out_of_range",
        ),
        ("digest", json!("0".repeat(64)), "digest_mismatch"),
    ] {
        let mut bad = params.clone();
        bad["carried"]["streams"][0][field] = value;
        for op in [Op::Diverged, Op::Import] {
            let error = request(op, &bad).unwrap_err();
            assert_eq!(error.code, RefusalCode::CarriedStreamInvalid);
            assert_eq!(
                error.detail,
                Some(
                    json!({"sessionRef":bad["carried"]["streams"][0]["sessionRef"],"reason":reason})
                )
            );
        }
    }
    let mut extra = params.clone();
    let mut extra_stream = extra["carried"]["streams"][0].clone();
    extra_stream["sessionRef"] = json!("0".repeat(32));
    extra["carried"]["streams"]
        .as_array_mut()
        .unwrap()
        .push(extra_stream);
    assert_eq!(
        code(request(Op::Import, &extra)),
        RefusalCode::InvalidRequest
    );
    let mut wrong_ref = params.clone();
    wrong_ref["carried"]["agent_id"] = json!("different-agent");
    assert_eq!(
        code(request(Op::Import, &wrong_ref)),
        RefusalCode::InvalidRequest
    );
    wrong_ref["refs"][0]["ref"] = json!("different-agent");
    let wrong_agent = request(Op::Import, &wrong_ref).unwrap_err();
    assert_eq!(wrong_agent.code, RefusalCode::CarriedStreamInvalid);
    assert_eq!(
        wrong_agent.detail,
        Some(json!({"sessionRef":item["sessionRef"],"reason":"wrong_agent"}))
    );

    let mut empty = params;
    empty["carried"]["streams"] = json!([]);
    assert_eq!(request(Op::Import, &empty).unwrap(), json!({"items":[]}));
    assert_eq!(request(Op::Activate, &empty).unwrap(), json!({}));
    assert_eq!(
        receiver.sql("SELECT step FROM agent_move_cuts"),
        ["activated"]
    );
    assert!(receiver.sql("SELECT flow_id FROM flows").is_empty());
}

#[test]
fn carried_plain_read_retries_an_inconsistent_page_and_accepts_short_pages() {
    use std::sync::atomic::{AtomicBool, Ordering};

    struct PagedDoor {
        inner: Arc<FakeDoor>,
        empty_page: AtomicBool,
    }
    impl Door for PagedDoor {
        fn call(&self, op: &str, mut params: Value) -> Result<Value, WireError> {
            assert_eq!(op, "session.read");
            assert!(params.get("cutId").is_none());
            assert!(params.get("stream").is_none());
            params["limit"] = json!(params["limit"].as_u64().unwrap().min(73));
            let mut page = self.inner.call(op, params)?;
            if self.empty_page.load(Ordering::Relaxed) {
                page["bytes"] = json!("");
                page["endOffset"] = page["fromOffset"].clone();
            }
            Ok(page)
        }
    }

    let door = FakeDoor::new();
    let item = stream(&door);
    assert!(item["endOffset"].as_u64().unwrap() > 73);
    let receiver = Computer::new("carried-paged", &door);
    let paged = Arc::new(PagedDoor {
        inner: door,
        empty_page: AtomicBool::new(true),
    });
    receiver.module.agent_data.set_door(paged.clone());
    let params = params("move", BACK, &item);
    assert_eq!(
        code(receiver.call(Op::Import.method(), params.clone())),
        RefusalCode::Unavailable
    );
    assert!(receiver.sql("SELECT step FROM agent_move_cuts").is_empty());
    paged.empty_page.store(false, Ordering::Relaxed);
    let imported = receiver.call(Op::Import.method(), params).unwrap();
    assert_eq!(imported["items"][0]["digest"], item["digest"]);
}
