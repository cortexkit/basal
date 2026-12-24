use super::*;

const FED: &str = "fed:00000000000000000000000000000001:mock";

pub(super) struct Attempt {
    pub run: String,
    pub provider: String,
    pub op: String,
    pub input: Value,
    pub key: String,
    pub identity: subc_protocol::BindIdentity,
    pub intent_provider: Option<String>,
}

pub(super) struct Routing {
    pub routes: Option<Value>,
    pub marked: bool,
    pub clash: bool,
    pub scope: Option<(String, basal_host::flow_scope::RegisteredScope)>,
    attempts: Vec<Attempt>,
    reply: Option<Result<Value, WireError>>,
    late_reply: Option<Value>,
    late_refusal: Option<WireError>,
    custody_attempts: Vec<(String, String)>,
}

impl Routing {
    pub(super) fn send(&mut self, core: &Core, mut attempt: Attempt) -> Result<Value, WireError> {
        if attempt.provider != "mock" {
            let store = core.store.lock().unwrap();
            attempt.intent_provider = store
                .as_ref()
                .unwrap()
                .read(|conn| {
                    Ok(conn.query_row(
                        "SELECT target_provider FROM codemode_calls
                 WHERE idempotency_key=?1 AND intent_at IS NOT NULL AND entered_at IS NOT NULL",
                        [&attempt.key],
                        |row| row.get::<_, Option<String>>(0),
                    )?)
                })
                .expect("durable intent before dispatch");
        }
        let reply = self
            .reply
            .clone()
            .unwrap_or_else(|| Ok(attempt.input.clone()));
        self.attempts.push(attempt);
        reply
    }

    pub(super) fn custody(&mut self, provider: &str, op: &str) -> Result<Value, WireError> {
        self.custody_attempts.push((provider.into(), op.into()));
        if let Some(refusal) = &self.late_refusal {
            return Err(refusal.clone());
        }
        Ok(match op {
            "late_results" => {
                let attempt = self.attempts.last().unwrap();
                let scope = &self.scope.as_ref().unwrap().1.selector;
                let entry = self.late_reply.as_ref().map(|result| json!({
                    "kind":"result", "owner":"reserved:prefrontal", "ref":scope.scope_ref,
                    "scope_epoch":scope.epoch, "custodian":"reserved:basal", "call_key":attempt.key,
                    "event_id":"held-remote-error", "settled_at":100, "result":result
                }));
                json!({"entries":entry.into_iter().collect::<Vec<_>>(),
                    "cursor":{"provider_incarnation":"synthetic-target","seq":1},"more":false})
            }
            "late_results.ack" => json!({}),
            _ => panic!("unexpected custody operation {op}"),
        })
    }
}

fn rig_with_routes(tag: &str, open_routes: bool, marked: bool) -> Rig {
    let rig = rig(tag, false);
    *rig.core.routing.lock().unwrap() = Some(Routing {
        routes: open_routes.then(|| {
            json!({"mock": {
                "argument":"machine", "description":"Run on another computer.",
                "values":[{"value":"Fixture Desktop", "provider":FED}]
            }})
        }),
        marked,
        clash: false,
        scope: None,
        attempts: Vec::new(),
        reply: None,
        late_reply: None,
        late_refusal: None,
        custody_attempts: Vec::new(),
    });
    rig
}

fn run(rig: &Rig, code: &str) -> Value {
    call(rig, "route-test", code, Duration::from_secs(30))["structuredContent"].clone()
}

#[test]
fn routed_dispatch_uses_run_scope_and_durable_target_with_stripped_arguments() {
    let rig = rig_with_routes("routed-dispatch", true, true);
    let result = run(
        &rig,
        "return await tools.echo({n:12, machine:'Fixture Desktop'});",
    );
    assert_eq!(result["status"], "completed", "{result}");
    let routing = rig.core.routing.lock().unwrap();
    let routing = routing.as_ref().unwrap();
    let [attempt] = routing.attempts.as_slice() else {
        panic!("expected one dispatch");
    };
    assert_eq!(attempt.provider, FED);
    assert_eq!(attempt.op, "echo");
    assert_eq!(attempt.input, json!({"n":12}));
    assert_eq!(result["value"], json!({"n":12}));
    assert_eq!(attempt.intent_provider.as_deref(), Some(FED));
    assert_eq!(attempt.identity, context().bind_identity);
    let (run, scope) = routing.scope.as_ref().unwrap();
    assert_eq!(run, &attempt.run);
    assert_eq!(scope.selector.scope_ref, result["run_id"].as_str().unwrap());
    assert_eq!(scope.selector.epoch, 19);
    assert!(scope.targets.contains(FED));
}

#[test]
fn tool_routes_only_change_calls_that_choose_a_route_on_a_marked_tool() {
    for (tag, routes, marked, code, input) in [
        (
            "routes-disabled",
            false,
            true,
            "return await tools.echo({n:1,machine:'Fixture Desktop'});",
            json!({"n":1,"machine":"Fixture Desktop"}),
        ),
        (
            "routes-unmarked",
            true,
            false,
            "return await tools.echo({n:1,machine:'Fixture Desktop'});",
            json!({"n":1,"machine":"Fixture Desktop"}),
        ),
        (
            "routes-unused",
            true,
            true,
            "return await tools.echo({n:1});",
            json!({"n":1}),
        ),
    ] {
        let rig = rig_with_routes(tag, routes, marked);
        let result = run(&rig, code);
        assert_eq!(result["status"], "completed", "{result}");
        assert_eq!(result["value"], input);
        let routing = rig.core.routing.lock().unwrap();
        let routing = routing.as_ref().unwrap();
        let [attempt] = routing.attempts.as_slice() else {
            panic!("expected one dispatch");
        };
        assert_eq!(attempt.provider, "mock");
        assert_eq!(attempt.input, input);
        assert_eq!(attempt.intent_provider, None);
        assert_eq!(
            routing.scope.as_ref().unwrap().1.targets.contains(FED),
            routes && marked
        );
    }
}

#[test]
fn tool_routes_reject_unknown_and_non_string_values_without_sending() {
    let rig = rig_with_routes("routes-invalid-value", true, true);
    let result = run(
        &rig,
        r#"
        const messages = [];
        for (const machine of ['Unknown Desk', 17]) {
            try { await tools.echo({n:1, machine}); }
            catch (e) { messages.push(e.message); }
        }
        return messages;
    "#,
    );
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(
        result["value"],
        json!([
            "Unknown machine \"Unknown Desk\". Use one of: Fixture Desktop.",
            "Unknown machine \"17\". Use one of: Fixture Desktop."
        ])
    );
    assert!(
        rig.core
            .routing
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .attempts
            .is_empty()
    );
}

const CATCH_REPLY: &str = r#"
    try { return await tools.echo({n:7, machine:'Fixture Desktop'}); }
    catch (e) { return {code:e.code, message:e.message, detail:e.detail}; }
"#;

#[test]
fn tool_routes_attribute_a_target_error_without_changing_its_code_or_detail() {
    let rig = rig_with_routes("routes-target-error", true, true);
    let detail = json!({"retry_after_ms":400});
    rig.core.routing.lock().unwrap().as_mut().unwrap().reply =
        Some(Err(WireError::RefusedDetails {
            code: "rate_limited".into(),
            message: "Slow down.".into(),
            detail: detail.clone(),
        }));
    let result = run(&rig, CATCH_REPLY);
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(
        result["value"],
        json!({"code":"rate_limited","message":"Slow down.\nRan on Fixture Desktop.","detail":detail})
    );
}

#[test]
fn tool_routes_get_held_results_and_attribution_from_the_target_provider() {
    let rig = rig_with_routes("routes-held", true, true);
    let late_error = json!({"content":[{"type":"text","text":"Slow down."}],
        "isError":true,"errorCode":"rate_limited","structuredContent":{"retry_after_ms":400}});
    // The default catalog declares tool-result/v1; the alternate provider is
    // deliberately absent from the daemon's catalog.
    *rig.core.tool_result.lock().unwrap() = Some(late_error.clone());
    {
        let mut routing = rig.core.routing.lock().unwrap();
        let routing = routing.as_mut().unwrap();
        routing.late_reply = Some(late_error);
        routing.reply = Some(Ok(json!({"content":[{"type":"text","text":"Working"}],
            "held":{"reason":"running"}})));
    }
    let result = run(&rig, CATCH_REPLY);
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(
        result["value"],
        json!({"code":"rate_limited",
        "message":"Slow down.\nRan on Fixture Desktop.","detail":{"retry_after_ms":400}})
    );
    let routing = rig.core.routing.lock().unwrap();
    let routing = routing.as_ref().unwrap();
    assert_eq!(routing.attempts.len(), 1);
    assert!(
        routing
            .custody_attempts
            .iter()
            .all(|(provider, _)| provider == FED)
    );
    assert!(
        routing
            .custody_attempts
            .iter()
            .any(|(_, op)| op == "late_results.ack")
    );
}

#[test]
fn tool_routes_a_scope_that_ended_on_the_other_computer_fails_only_its_call() {
    let refusal = || WireError::Refused {
        code: "scope_ended".into(),
        message: "The run's scope ended there.".into(),
    };
    let rig = rig_with_routes("routes-remote-scope", true, true);
    rig.core.routing.lock().unwrap().as_mut().unwrap().reply = Some(Err(refusal()));
    let result = run(&rig, CATCH_REPLY);
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(
        result["value"],
        json!({"code":"scope_ended",
            "message":"The run's scope ended there.\nRan on Fixture Desktop."})
    );

    // The same end while the call is held there.
    let rig = rig_with_routes("routes-remote-scope-held", true, true);
    *rig.core.tool_result.lock().unwrap() = Some(json!({}));
    {
        let mut routing = rig.core.routing.lock().unwrap();
        let routing = routing.as_mut().unwrap();
        routing.late_refusal = Some(refusal());
        routing.reply = Some(Ok(json!({"content":[{"type":"text","text":"Working"}],
            "held":{"reason":"running"}})));
    }
    let result = run(&rig, CATCH_REPLY);
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(result["value"]["code"], "connection_lost");
    assert_eq!(result["calls"][0]["outcome"], "outcome_unknown");

    // A route that can't be opened because the run's own scope ended.
    let rig = rig_with_routes("routes-own-scope", true, true);
    rig.core.routing.lock().unwrap().as_mut().unwrap().reply = Some(Err(WireError::Typed(
        basal_host::flow_refusal::FlowRefusal::new(
            basal_host::flow_refusal::RefusalReason::ScopeEnded,
            "",
            "",
        ),
    )));
    let result = run(&rig, CATCH_REPLY);
    assert_eq!(result["status"], "interrupted", "{result}");
    assert_eq!(result["error"]["code"], "scope_ended");
    // Without words from the daemon, Basal's own don't speak of a flow.
    let message = result["error"]["message"].as_str().unwrap();
    assert!(message.starts_with("The program was stopped"), "{message}");
}

#[test]
fn tool_routes_uncertain_federation_refusals_do_not_retry_or_claim_attribution() {
    let rig = rig_with_routes("routes-fed-refusal", true, true);
    rig.core.routing.lock().unwrap().as_mut().unwrap().reply = Some(Err(WireError::Refused {
        code: "fed_fixture_error".into(),
        message: "Target connection closed.".into(),
    }));
    let result = run(&rig, CATCH_REPLY);
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(
        result["value"],
        json!({"code":"outcome_unknown","message":"Target connection closed."})
    );
    assert_eq!(result["calls"][0]["outcome"], "outcome_unknown");
    assert_eq!(
        rig.core
            .routing
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .attempts
            .len(),
        1
    );
}

#[test]
fn tool_routes_schema_clash_refuses_the_run_before_worker_start() {
    let rig = rig_with_routes("routes-schema-clash", true, true);
    rig.core.routing.lock().unwrap().as_mut().unwrap().clash = true;
    let result = run(&rig, "return 1;");
    assert_eq!(result["status"], "failed", "{result}");
    assert_eq!(result["error"]["code"], "codemode_unavailable");
    assert!(
        result["error"]["message"]
            .as_str()
            .unwrap()
            .contains("tool_routes argument 'machine' clashes"),
        "{result}"
    );
    assert!(
        rig.core
            .routing
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .scope
            .is_none()
    );
    assert_eq!(rig.core.closes.lock().unwrap().len(), 1);
}

#[test]
fn tool_routes_malformed_open_reply_refuses_the_run() {
    let rig = rig_with_routes("routes-malformed", true, true);
    let mut routing = rig.core.routing.lock().unwrap();
    routing.as_mut().unwrap().routes.as_mut().unwrap()["mock"]["values"][0]["value"] = json!("");
    drop(routing);
    let result = run(&rig, "return 1;");
    assert_eq!(result["status"], "failed", "{result}");
    assert_eq!(result["error"]["code"], "codemode_unavailable");
    assert!(
        result["error"]["message"]
            .as_str()
            .unwrap()
            .contains("invalid tool_routes"),
        "{result}"
    );
    assert!(
        rig.core
            .routing
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .scope
            .is_none()
    );
}
