//! Live codemode calls run under the head scope carried by the runner.
//! The provider probe is real daemon traffic, not a fabricated tool context.

use super::*;

use basal_rig::carrier::PROBE;

fn request(code: &str, key: &str) -> Value {
    json!({"name":"codemode","call_key":key,"arguments":{"code":code}})
}

fn cpu_exhausted(reply: &Reply) -> bool {
    reply.as_ref().is_ok_and(|v| {
        v["structuredContent"]["status"] == "budget_exhausted:js_cpu"
            && v["structuredContent"]["budget"] == "js_cpu"
            && v["structuredContent"]["error"]["code"] == "budget_exhausted:js_cpu"
            && v["isError"] == true
            && v["errorCode"] == "budget_exhausted"
    })
}

async fn closed(rig: &Rig, agent: &Agent, key: &str, case: &mut Case) -> Option<Value> {
    let admitted = rig.basal.codemode_call(key);
    case.check(
        "basal persisted the actual keyed run",
        admitted.as_ref().is_ok_and(|r| r.is_some()),
        json!(&admitted),
    );
    let admitted = admitted.ok()??;
    case.check(
        "basal's admitted agent is the invoking agent",
        admitted["agent_id"] == agent.id,
        admitted.clone(),
    );
    let run_id = admitted["run_id"].as_str()?;
    let scope = poll(Duration::from_secs(10), || async {
        rig.core
            .codemode_scope(run_id)
            .ok()?
            .filter(|s| s["lifecycle"] == "terminal" && s["end_settled"] == true)
    })
    .await;
    case.check(
        "core terminalized the run and settled its daemon scope end",
        scope.is_some(),
        json!({"scope":scope,"current":rig.core.codemode_scope(run_id)}),
    );
    let scope = scope?;
    case.record("owner_scope", scope.clone());
    case.check(
        "core's scope belongs to the same invoking agent",
        scope["agent_id"] == agent.id,
        scope.clone(),
    );
    let later = rig.client.closed_run_probe(&agent.id, scope["selector"].clone(), json!({"name":"probe_echo","arguments":{"text":"must not arrive"},"call_key":format!("{key}-closed")})).await;
    case.check(
        "the daemon refuses a later call on the closed scope before probe dispatch",
        matches!(code(&later), Some("scope_ended" | "scope_not_live")),
        evidence(&later),
    );
    Some(json!({"run_id":run_id,"scope":scope}))
}

pub(super) async fn run(rig: &Rig, agent: &Agent, tag: &str) -> Vec<Case> {
    let mut setup = Case::new("codemode: programs do not send a runner note");
    let before = rig.client.observe_head(&agent.id).await;
    if !setup.check(
        "read the hired head's first runner receipt before codemode",
        before
            .as_ref()
            .is_ok_and(|value| value["accepted_notes"] == 1),
        evidence(&before),
    ) {
        return vec![setup];
    }
    let mut success = Case::new("codemode: live probe, console and return value");
    let missing = rig.client.head_tool(&agent.id, PROBE, json!({"name":"probe_echo","arguments":{"text":"no run"},"call_key":format!("rig-no-run-{tag}")})).await;
    success.check(
        "the probe refuses an agent scope without run_id",
        code(&missing) == Some("run_scope_required"),
        evidence(&missing),
    );
    let key = format!("rig-codemode-{tag}");
    let program = "const echoed = await tools.probe_echo({text: 'rig echo'}); console.log('rig console'); return {answer: 42, echoed};";
    let reply = rig
        .client
        .head_tool(&agent.id, "basal", request(program, &key))
        .await;
    success.record("tool_reply", evidence(&reply));
    success.check(
        "the program completed and returned 42",
        reply.as_ref().is_ok_and(|v| {
            v["structuredContent"]["status"] == "completed"
                && v["structuredContent"]["value"]["answer"] == 42
        }),
        evidence(&reply),
    );
    success.check(
        "console.log output is captured",
        reply.as_ref().is_ok_and(|v| {
            v["structuredContent"]["output"]
                .as_str()
                .is_some_and(|s| s.contains("rig console"))
        }),
        evidence(&reply),
    );
    if let Some(ended) = closed(rig, agent, &key, &mut success).await {
        let catalog = &ended["scope"]["catalog"];
        success.check(
            "core's open catalog contains the probe and excludes codemode",
            catalog.as_array().is_some_and(|entries| {
                entries
                    .iter()
                    .any(|e| e == &json!({"tool":"probe_echo","module":PROBE,"op":"probe_echo"}))
                    && entries.iter().all(|e| {
                        e["tool"] != "codemode"
                            && !(e["module"] == "basal" && e["op"] == "codemode")
                    })
            }),
            catalog.clone(),
        );
        success.check(
            "the probe received the actual agent_id and run_id in its daemon stamp",
            reply.as_ref().is_ok_and(|v| {
                v["structuredContent"]["value"]["echoed"]
                    == json!({"text":"rig echo","agent_id":agent.id,"run_id":ended["run_id"]})
            }),
            evidence(&reply),
        );
    }

    let mut cpu = Case::new("codemode: infinite loop exhausts CPU and closes scope");
    let key = format!("rig-codemode-cpu-{tag}");
    let reply = rig
        .client
        .head_tool(&agent.id, "basal", request("while (true) {}", &key))
        .await;
    cpu.record("tool_reply", evidence(&reply));
    cpu.check(
        "an infinite loop ends with the JavaScript CPU budget refusal",
        cpu_exhausted(&reply),
        evidence(&reply),
    );
    closed(rig, agent, &key, &mut cpu).await;
    let after = rig.client.observe_head(&agent.id).await;
    setup.check(
        "neither codemode program sent a note beyond the hire's first note",
        before.is_ok() && before == after,
        json!({"before":evidence(&before),"after":evidence(&after)}),
    );

    let ungranted = Case::skipped(
        "codemode: an ungranted worker is refused not_granted",
        "Prefrontal 16cd2fa48 grants codemode to every registered head; only real worker scopes lack it. Plugin worker registration requires an existing live task, which this rig does not launch. Core covers the refusal in codemode_scope::tests::workers_do_not_hold_the_codemode_grant; basal preserves it in refused_open_preserves_core_code_and_detail_without_worker. No worker scope is fabricated.",
    );
    vec![setup, success, cpu, ungranted]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_budget_requires_matching_terminal_status_and_error() {
        let reply = json!({
            "isError":true,"errorCode":"budget_exhausted",
            "structuredContent":{"status":"budget_exhausted:js_cpu","budget":"js_cpu",
                "error":{"code":"budget_exhausted:js_cpu"}}
        });
        assert!(cpu_exhausted(&Ok(reply.clone())));
        for (path, value) in [
            ("/structuredContent/status", json!("completed")),
            ("/structuredContent/budget", json!("memory")),
            (
                "/structuredContent/error/code",
                json!("budget_exhausted:wall"),
            ),
            ("/errorCode", json!("budget_exhausted:js_cpu")),
            ("/isError", json!(false)),
        ] {
            let mut wrong = reply.clone();
            *wrong.pointer_mut(path).unwrap() = value;
            assert!(!cpu_exhausted(&Ok(wrong)), "{path}");
        }
    }

    #[test]
    fn live_call_uses_the_protocol_tool_request_not_a_management_envelope() {
        let call: subc_protocol::tool_call::ToolCallRequest =
            serde_json::from_value(request("return 42;", "rig-key")).unwrap();
        assert_eq!(call.name, "codemode");
        assert_eq!(call.arguments, json!({"code":"return 42;"}));
        assert_eq!(call.call_key.as_deref(), Some("rig-key"));
    }
}
