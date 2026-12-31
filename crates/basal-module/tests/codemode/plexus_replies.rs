use super::*;

macro_rules! held_sample {
    ($name:literal) => {
        serde_json::from_str::<Value>(include_str!(concat!(
            "../../../../test-vectors/plexus-held-program-calls-v1/",
            $name,
            ".json"
        )))
        .unwrap()
    };
}

pub(super) struct Provider {
    request: Value,
    reply: Value,
    pending: Option<Value>,
    withdrawal: Option<Value>,
    calls: Vec<(String, String)>,
    reads: usize,
    acks: Vec<Value>,
    withdrawals: Vec<Value>,
}

impl Provider {
    fn new(vector: Value) -> Self {
        Self {
            request: vector["request"].clone(),
            reply: vector["reply"].clone(),
            pending: None,
            withdrawal: None,
            calls: Vec::new(),
            reads: 0,
            acks: Vec::new(),
            withdrawals: Vec::new(),
        }
    }

    fn name(&self) -> &str {
        self.request["name"].as_str().unwrap()
    }

    pub(super) fn entry(&self) -> basal_host::run_scope::CatalogEntry {
        basal_host::run_scope::CatalogEntry {
            tool: self.name().into(),
            module: "plexus".into(),
            op: self.name().into(),
        }
    }

    pub(super) fn daemon_catalog(&self) -> Value {
        json!({"modules":[{"module_id":"plexus","capabilities":{"provides":[
            cortexkit_role_tool_provider::CALL_MODES_CAPABILITY,
            basal_host::run_scope::TOOL_CATALOG_DYNAMIC_CAPABILITY
        ]},"roles":[{"role":"tool_provider","identity_scope":[],"concurrency":"module_managed",
            "emits_push":false,"sub_supervises":false,"tools":[]}]}]})
    }

    pub(super) fn role_catalog(&self) -> Value {
        json!({"generation":"test","catalog_digest":"test","tools":[{
            "name":self.name(),"schema_digest":"0".repeat(64),"semantics":1,
            "capabilities":["plugin:synthetic"],"input_schema":{"type":"object"},
            "modes":["codemode"],"result_format":"tool-result/v1"
        }]})
    }

    pub(super) fn tool(&mut self, route: &str, name: &str, arguments: Value, key: &str) -> Value {
        assert_eq!(name, self.name());
        assert_eq!(arguments, self.request["arguments"]);
        assert!(key.starts_with("bk1-"));
        assert!(route.starts_with("codemode:"));
        self.calls.push((route.into(), key.into()));
        self.reply.clone()
    }

    pub(super) fn role(&mut self, route: &str, name: &str, arguments: Value) -> Value {
        let (call_route, call_key) = self.calls.last().unwrap();
        assert_eq!(route, call_route);
        match name {
            "late_results" => {
                self.reads += 1;
                self.pending.clone().unwrap_or_else(|| {
                    let cursor = self.acks.last().cloned().unwrap_or_else(
                        || json!({"provider_incarnation":"plexus-start-1","seq":0}),
                    );
                    json!({"cursor":cursor,"entries":[],"more":false})
                })
            }
            "late_results.ack" => {
                let page = self
                    .pending
                    .take()
                    .expect("only a delivered page should be acked");
                assert_eq!(arguments, json!({"through":page["cursor"]}));
                self.acks.push(arguments["through"].clone());
                held_sample!("acknowledgement")["reply"].clone()
            }
            "tool.withdraw" => {
                assert_eq!(arguments["call_key"], call_key.as_str());
                self.withdrawals.push(arguments);
                self.withdrawal
                    .take()
                    .expect("only one withdrawal should be sent")
            }
            _ => panic!("unexpected Plexus role call {name}"),
        }
    }
}

const SAVE: &str = "return await tools.zeta_edit({page:'Garden plan'});";
const CATCH_SAVE: &str = r#"
    try { await tools.zeta_edit({page:'Garden plan'}); }
    catch (e) {
        return { continued: true, code: e.code, message: e.message,
            detail: e.detail, outcome: e.outcome };
    }
    return { unexpected_success: true };
"#;
const WAIT: Duration = Duration::from_secs(30);

fn replay(rig: &Rig, f: impl FnOnce(&mut Provider)) {
    f(rig.core.plexus_replay.lock().unwrap().as_mut().unwrap());
}

fn completed(rig: &Rig, key: &str, code: &str) -> Value {
    let result = call(rig, key, code, WAIT)["structuredContent"].clone();
    assert_eq!(result["status"], "completed", "{result}");
    result
}

fn begin_hold(rig: &Rig, code: &str) -> String {
    let result = call(rig, "held", code, Duration::ZERO);
    assert_eq!(result["structuredContent"]["status"], "running", "{result}");
    wait_for("Plexus late-results read", || {
        rig.core
            .plexus_replay
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .reads
            > 0
    });
    result["structuredContent"]["run_id"]
        .as_str()
        .unwrap()
        .into()
}

fn address(entry: &mut Value, run: &str, key: &str) {
    // The local daemon stamps a different run id and epoch. Preserve the
    // recorded outcome and cursor; only bind the entry to the issued call.
    entry["ref"] = json!(run);
    entry["scope_epoch"] = json!(19);
    entry["call_key"] = json!(key);
    entry["event_id"] = json!(format!("held:reserved:basal:{key}"));
}

#[test]
fn yes_delivers_the_direct_value_and_acks_past_a_finished_run() {
    let rig = rig("plexus-yes", false);
    let hold = held_sample!("hold");
    let yes = held_sample!("yes");
    let mut provider = Provider::new(hold.clone());
    provider.reply = yes["reply"]["entries"][0]["result"].clone();
    *rig.core.plexus_replay.lock().unwrap() = Some(provider);

    let direct = completed(&rig, "direct", SAVE);
    assert_eq!(direct["value"], json!({"saved":true}));
    replay(&rig, |provider| provider.reply = hold["reply"].clone());
    let held_run = begin_hold(&rig, SAVE);
    replay(&rig, |provider| {
        let mut page = yes["reply"].clone();
        let entries = page["entries"].as_array_mut().unwrap();
        let mut finished = entries[0].clone();
        address(
            &mut finished,
            direct["run_id"].as_str().unwrap(),
            &provider.calls[0].1,
        );
        finished["result"]["structuredContent"] = json!({"from_finished_run":true});
        address(&mut entries[0], &held_run, &provider.calls[1].1);
        entries.insert(0, finished);
        provider.pending = Some(page);
    });
    let held = completed(&rig, "held", SAVE);
    assert_eq!(held["value"], direct["value"]);
    assert_eq!(held["calls"][0]["waited_on_person"], true);
    replay(&rig, |provider| {
        assert_eq!(provider.calls.len(), 2, "the held action was not resent");
        let ack = held_sample!("acknowledgement");
        assert_eq!(
            provider.acks.as_slice(),
            &[ack["request"]["arguments"]["through"].clone()]
        );
    });
}

#[test]
fn not_started_settles_without_resending_and_says_why() {
    let no = held_sample!("no")["reply"].clone();
    let expiry = held_sample!("expiry")["reply"].clone();
    let mut outdated = no.clone();
    outdated["entries"][0]["reason"] = json!("withdrawn");
    outdated["entries"][0]["detail"]["consent"] = json!("outdated");
    let mut scope_ended = no.clone();
    scope_ended["entries"][0]["reason"] = json!("scope_ended");
    scope_ended["entries"][0]["detail"]["consent"] = json!("scope_ended");
    let mut future = no.clone();
    future["entries"][0]["reason"] = json!("future_reason");
    future["entries"][0]
        .as_object_mut()
        .unwrap()
        .remove("detail");

    for (page, message, consent) in [
        (
            no,
            "the person said no, so nothing was done",
            Some("denied"),
        ),
        (
            expiry,
            "the person didn't answer in time, so nothing was done",
            Some("expired"),
        ),
        (
            outdated,
            "the approval card was out of date, so nothing was done; call again, and the person is asked anew",
            Some("outdated"),
        ),
        (
            scope_ended,
            "provider did not start the call: scope_ended",
            Some("scope_ended"),
        ),
        (
            future,
            "provider did not start the call: future_reason",
            None,
        ),
    ] {
        let rig = rig("plexus-not-started", false);
        *rig.core.plexus_replay.lock().unwrap() = Some(Provider::new(held_sample!("hold")));
        let run = begin_hold(&rig, CATCH_SAVE);
        let cursor = page["cursor"].clone();
        replay(&rig, |provider| {
            let mut page = page;
            address(&mut page["entries"][0], &run, &provider.calls[0].1);
            provider.pending = Some(page);
        });
        let result = completed(&rig, "held", CATCH_SAVE);
        let caught = &result["value"];
        assert_eq!(caught["continued"], true);
        assert_eq!(caught["code"], "not_started");
        assert_eq!(caught["outcome"], "withdrawn");
        assert_eq!(caught["detail"]["consent"].as_str(), consent);
        assert_eq!(caught["message"], message);
        replay(&rig, |provider| {
            assert_eq!(provider.calls.len(), 1);
            assert!(provider.withdrawals.is_empty());
            assert_eq!(provider.acks.as_slice(), &[cursor]);
        });
    }
}

#[test]
fn reduced_result_is_not_a_guarantee_the_call_never_ran() {
    let rig = rig("plexus-reduced", false);
    *rig.core.plexus_replay.lock().unwrap() = Some(Provider::new(held_sample!("hold")));
    let run = begin_hold(&rig, CATCH_SAVE);
    replay(&rig, |provider| {
        let mut page = held_sample!("yes")["reply"].clone();
        let entry = &mut page["entries"][0];
        address(entry, &run, &provider.calls[0].1);
        entry.as_object_mut().unwrap().remove("result");
        entry["reduced"] = json!(true);
        entry["outcome"] = json!("ok");
        provider.pending = Some(page);
    });
    let result = completed(&rig, "held", CATCH_SAVE);
    let caught = &result["value"];
    assert_eq!(caught["continued"], true);
    assert_eq!(caught["outcome"], "outcome_unknown");
    assert_eq!(caught["code"], "result_reduced");
    assert_eq!(
        caught["message"],
        "the call was done, but its result is lost; don't repeat it"
    );
    replay(&rig, |provider| {
        assert_eq!(provider.calls.len(), 1);
        assert_eq!(provider.acks.len(), 1);
    });
}

#[test]
fn withdrawal_only_promises_nothing_ran_before_the_provider_claim() {
    for (vector, code, outcome, words) in [
        (
            held_sample!("withdrawal-before-the-claim"),
            "person_not_answered",
            "withdrawn",
            "nothing was done",
        ),
        (
            held_sample!("withdrawal-after-the-claim"),
            "outcome_unknown",
            "outcome_unknown",
            "can't say whether the call was done",
        ),
    ] {
        let rig = rig("plexus-withdrawal", false);
        let mut provider = Provider::new(held_sample!("hold"));
        provider.withdrawal = Some(vector["reply"].clone());
        *rig.core.plexus_replay.lock().unwrap() = Some(provider);
        let run = begin_hold(&rig, CATCH_SAVE);
        rig.fixture
            .clock
            .advance(basal_host::run_scope::PERSON_WAIT_MS);
        let result = completed(&rig, "held", CATCH_SAVE);
        let caught = &result["value"];
        assert_eq!(caught["continued"], true);
        assert_eq!(caught["code"], code);
        assert_eq!(caught["outcome"], outcome);
        assert!(
            caught["message"].as_str().unwrap().contains(words),
            "{caught}"
        );
        replay(&rig, |provider| {
            assert_eq!(provider.calls.len(), 1);
            assert_eq!(
                provider.withdrawals.as_slice(),
                &[json!({
                    "call_key":provider.calls[0].1,
                    "scope":{"owner":"reserved:prefrontal","ref":run,"scope_epoch":19}
                })]
            );
        });
    }
}

fn stop_withdrawal(reason: Value, expected_reason: Option<&str>, provider_reply: Value) {
    let rig = rig("plexus-stop-withdrawal", false);
    let mut provider = Provider::new(held_sample!("hold"));
    provider.withdrawal = Some(provider_reply);
    *rig.core.plexus_replay.lock().unwrap() = Some(provider);
    let run = begin_hold(&rig, SAVE);
    let request = ToolCallRequest::new("tool.withdraw", json!({"call_key":"held","reason":reason}));
    let withdraw = || {
        rig.fixture
            .module
            .handle_tool(&held_context(), request.clone(), Duration::ZERO)
            .unwrap()
    };
    let first = withdraw();
    assert_eq!(
        first,
        json!({"answer":"already_started","outcome":"unknown"})
    );
    assert_eq!(withdraw(), first);
    replay(&rig, |provider| {
        assert_eq!(provider.calls.len(), 1);
        let mut expected = json!({
            "call_key":provider.calls[0].1,
            "scope":{"owner":"reserved:prefrontal","ref":run,"scope_epoch":19}
        });
        if let Some(reason) = expected_reason {
            expected["reason"] = json!(reason);
        }
        assert_eq!(provider.withdrawals.as_slice(), &[expected]);
    });
    let cancelled = call(&rig, "held", SAVE, WAIT);
    assert_eq!(cancelled["structuredContent"]["status"], "cancelled");
    assert_eq!(
        cancelled["structuredContent"]["calls"][0]["outcome"],
        "withdrawn"
    );
}

#[test]
fn a_person_stop_withdrawal_reaches_the_provider_and_keeps_its_saved_answer() {
    stop_withdrawal(
        json!("person_stopped"),
        Some("person_stopped"),
        json!({"answer":"withdrawn"}),
    );
}

#[test]
fn an_open_stop_withdrawal_reason_reaches_the_provider() {
    stop_withdrawal(
        json!("Person Stopped"),
        Some("Person Stopped"),
        json!({"answer":"withdrawn"}),
    );
}

#[test]
fn a_non_string_stop_withdrawal_reason_is_ignored_without_a_refusal() {
    stop_withdrawal(json!(17), None, json!({"answer":"withdrawn"}));
}

#[test]
fn vendor_error_keeps_the_service_message_in_the_caught_error() {
    let vector: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/plexus-plugin-codemode-v2/vendor-error.json"
    ))
    .unwrap();
    let rig = rig("plexus-vendor-error", false);
    *rig.core.plexus_replay.lock().unwrap() = Some(Provider::new(vector.clone()));
    let result = completed(
        &rig,
        "vendor-error",
        r#"
            try { await tools.zeta_search({}); }
            catch (e) {
                return { code: e.code, message: e.message,
                    service_message: e.detail.service_message };
            }
        "#,
    );
    let caught = &result["value"];
    assert_eq!(caught["code"], "mcp_tool_error");
    let message = vector["reply"]["structuredContent"]["message"]
        .as_str()
        .unwrap();
    assert_eq!(caught["message"], format!("mcp_tool_error: {message}"));
    assert_eq!(caught["service_message"], "Issue LIN-1 was not found.");
}
