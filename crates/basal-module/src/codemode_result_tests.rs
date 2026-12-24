use super::*;
use cortexkit_role_tool_provider::result::{MAX_RESULT_BYTES, ToolResult, validate};

fn successful_run() -> Value {
    json!({"status":"completed","value":{"answer":42},"output":"partial\nλ\n",
        "calls":[{"tool":"echo","outcome":"completed","waited_on_person":false,"duration_ms":8}],
        "warnings":[],"duration_ms":10,"person_wait_ms":0,"call_count":1,"keyless":false,
        "catalog_digest":"catalog"})
}

fn text(result: &Value) -> &str {
    result["content"][0]["text"].as_str().unwrap()
}

#[test]
fn an_unspent_model_budget_is_left_out_of_the_text() {
    let budget = json!({"limit":0.50,"spent":0.0,"remaining":0.50});
    let mut run = successful_run();
    run["budgets"] = json!({"model_cost_usd":budget});
    let reply = render("codemode:example", run);
    assert!(!text(&reply).contains("dollars"), "{}", text(&reply));
    assert_eq!(
        reply["structuredContent"]["budgets"]["model_cost_usd"],
        budget
    );
}

#[test]
fn model_dollar_spend_and_negative_remainder_render_in_both_formats() {
    let budget = json!({"limit":0.50,"spent":0.60,"remaining":-0.10});
    for output_size in [0, 4 * MAX_RESULT_BYTES] {
        let mut run = successful_run();
        run["output"] = "x".repeat(output_size).into();
        run["budgets"] = json!({"model_cost_usd":budget});
        let reply = render("codemode:example", run);
        assert!(
            text(&reply).contains("Model-call dollars: $0.6 spent · $-0.1 remaining (limit $0.5)")
        );
        assert_eq!(
            reply["structuredContent"]["budgets"]["model_cost_usd"],
            budget
        );
    }
}

const TABLE: &str = "\nTool | Outcome | Waited on person | Duration (ms)\n--- | --- | --- | ---\n";
const SUMMARY: &str = "\nSuccessful calls (summarised):\nTool | Calls | Total (ms) | Longest (ms)\n--- | --- | --- | ---\n";

fn call_row(tool: &str, outcome: &str, waited_on_person: bool, duration_ms: u64) -> Value {
    json!({"tool":tool,"outcome":outcome,"waited_on_person":waited_on_person,"duration_ms":duration_ms})
}

fn run_with_calls(calls: Vec<Value>) -> Value {
    json!({"status":"completed","duration_ms":100,"person_wait_ms":0,
        "call_count":calls.len(),"calls":calls})
}

#[test]
fn call_tables_keep_all_ten_rows_byte_for_byte() {
    let run = run_with_calls(vec![call_row("read", "ok", false, 8); 10]);
    let result = render("codemode:example", run);
    assert_eq!(
        text(&result),
        format!(
            "completed · 100 ms · 10 calls · person wait 0 ms\n{TABLE}{}",
            "read | ok | false | 8\n".repeat(10)
        )
    );
}

#[test]
fn call_tables_summarise_170_successful_reads() {
    let mut calls = vec![call_row("read", "ok", false, 20); 169];
    calls.push(call_row("read", "ok", false, 42));
    let run = run_with_calls(calls);
    let result = render("codemode:example", run.clone());
    assert_eq!(
        text(&result),
        format!(
            "completed · 100 ms · 170 calls · person wait 0 ms\n{SUMMARY}read | 170 | 3422 | 42\n"
        )
    );
    assert_eq!(result["structuredContent"]["calls"], run["calls"]);
}

#[test]
fn call_tables_list_exceptions_in_call_order_before_the_summary() {
    let mut calls = vec![
        call_row("read", "ok", true, 29),
        call_row("glob", "ok", false, 3),
        call_row("write", "error", false, 15),
    ];
    calls.extend(vec![call_row("read", "ok", false, 6); 30]);
    calls.push(call_row("glob", "refused", false, 4));
    calls.extend(vec![call_row("glob", "ok", false, 4); 16]);
    let mut run = run_with_calls(calls);
    run["person_wait_ms"] = 25.into();
    let result = render("codemode:example", run);
    assert_eq!(
        text(&result),
        format!(
            "completed · 100 ms · 50 calls · person wait 25 ms\n{TABLE}read | ok | true | 29\nwrite | error | false | 15\nglob | refused | false | 4\n{SUMMARY}read | 30 | 180 | 6\nglob | 17 | 67 | 4\n"
        )
    );
}

#[test]
fn call_tables_list_unknown_outcomes_without_an_empty_summary() {
    let unknown = json!({"tool":"read","outcome":"outcome_unknown","waited_on_person":false});
    let result = render("codemode:example", run_with_calls(vec![unknown; 11]));
    assert_eq!(
        text(&result),
        format!(
            "completed · 100 ms · 11 calls · person wait 0 ms\n{TABLE}{}\nWarning: Some calls have unknown outcomes and may still be running; they were never retried.\n",
            "read | outcome_unknown | false | —\n".repeat(11)
        )
    );
}

// The exact model-visible text, written out by hand. A change to these bytes
// changes what every agent reads, so it must be a deliberate edit here.
#[test]
fn content_text_snapshot() {
    let success = successful_run();
    let mut budget = success.clone();
    budget["status"] = "budget_exhausted:tool_calls".into();
    budget["error"] =
        json!({"code":"budget_exhausted:tool_calls","message":"run budget exhausted"});
    budget.as_object_mut().unwrap().remove("value");
    let mut refused = success.clone();
    refused["status"] = "failed".into();
    refused["error"] =
        json!({"code":"no_session","message":"browser_use (call 1) failed: No session."});
    refused["calls"][0]["outcome"] = "refused".into();
    refused["calls"][0]["code"] = "no_session".into();
    refused.as_object_mut().unwrap().remove("value");
    let mut unsettled = success.clone();
    unsettled["keyless"] = true.into();
    unsettled["calls"][0]["outcome"] = "outcome_unknown".into();
    unsettled["calls"][0]
        .as_object_mut()
        .unwrap()
        .remove("duration_ms");
    unsettled["warnings"] = json!([{"message":"Explicit warning"},{"code":"unknown"}]);
    let mut silent = success.clone();
    silent["output"] = "".into();
    silent["calls"] = json!([]);
    silent["call_count"] = 0.into();
    let cases = [
        (
            success,
            format!(
                "completed · 10 ms · 1 calls · person wait 0 ms\n\nReturn value:\n{{\n  \"answer\": 42\n}}\n\nOutput:\npartial\nλ\n{TABLE}echo | completed | false | 8\n"
            ),
            json!([]),
        ),
        (
            budget,
            format!(
                "budget_exhausted: tool_calls · 10 ms · 1 calls · person wait 0 ms\nError (budget_exhausted:tool_calls): run budget exhausted\n\nOutput:\npartial\nλ\n{TABLE}echo | completed | false | 8\n"
            ),
            json!([]),
        ),
        (
            refused,
            format!(
                "failed · 10 ms · 1 calls · person wait 0 ms\nError (no_session): browser_use (call 1) failed: No session.\n\nOutput:\npartial\nλ\n{TABLE}echo | refused | false | 8\n"
            ),
            json!([]),
        ),
        (
            unsettled,
            format!(
                "completed · 10 ms · 1 calls · person wait 0 ms\n\nReturn value:\n{{\n  \"answer\": 42\n}}\n\nOutput:\npartial\nλ\n{TABLE}echo | outcome_unknown | false | —\n\nWarning: Explicit warning\nWarning: {{\"code\":\"unknown\"}}\nWarning: This call had no key and can't be recovered if its reply is lost.\nWarning: Some calls have unknown outcomes and may still be running; they were never retried.\n"
            ),
            json!([{"message":"Explicit warning"},{"code":"unknown"},
                {"code":"keyless","message":"This call had no key and can't be recovered if its reply is lost."},
                {"code":"calls_unsettled","message":"Some calls have unknown outcomes and may still be running; they were never retried."}]),
        ),
        // No console output and no calls: neither heading is printed.
        (
            silent,
            "completed · 10 ms · 0 calls · person wait 0 ms\n\nReturn value:\n{\n  \"answer\": 42\n}\n"
                .to_owned(),
            json!([]),
        ),
    ];
    for (run, expected, warnings) in cases {
        let new = render("codemode:example", run.clone());
        assert_eq!(new["content"], json!([{"type":"text","text":expected}]));
        let decoded: ToolResult = serde_json::from_value(new.clone()).unwrap();
        validate(&decoded).unwrap();
        assert!(new.get("text").is_none());
        let mut fields = new["structuredContent"].clone();
        assert_eq!(fields["run_id"], "codemode:example");
        assert_eq!(fields["termination_reason"], run["status"]);
        for key in ["run_id", "termination_reason", "budget"] {
            fields.as_object_mut().unwrap().remove(key);
        }
        let mut expected_fields = run;
        expected_fields["warnings"] = warnings;
        assert_eq!(fields, expected_fields);
    }
}

#[test]
fn return_values_render_for_reading_while_structured_content_keeps_them_raw() {
    let multiline = "--- e327\n(1) Home / X\n  e4088 generic";
    for (value, expected) in [
        (json!(multiline), format!("\nReturn value:\n{multiline}\n")),
        (json!("ends with newline\n"), "\nReturn value:\nends with newline\n".to_owned()),
        (json!(null), "\nReturn value: none\n".to_owned()),
        (json!(7), "\nReturn value:\n7\n".to_owned()),
        (json!(true), "\nReturn value:\ntrue\n".to_owned()),
        (
            json!({"distinct":["{\"a\":1}"],"n":[1,2]}),
            "\nReturn value:\n{\n  \"distinct\": [\n    \"{\\\"a\\\":1}\"\n  ],\n  \"n\": [\n    1,\n    2\n  ]\n}\n"
                .to_owned(),
        ),
    ] {
        let mut run = successful_run();
        run["value"] = value.clone();
        run["output"] = "".into();
        run["calls"] = json!([]);
        run["call_count"] = 0.into();
        let result = render("codemode:example", run);
        assert_eq!(
            text(&result),
            format!("completed · 10 ms · 0 calls · person wait 0 ms\n{expected}")
        );
        assert_eq!(result["structuredContent"]["value"], value);
    }
}

#[test]
fn error_detail_is_plain_text_on_its_own_line() {
    let mut run = successful_run();
    run["status"] = "not_granted".into();
    run.as_object_mut().unwrap().remove("value");
    run["error"] =
        json!({"code":"not_granted","message":"refused \"here\"","detail":{"reason":"x"}});
    let result = render("codemode:example", run);
    assert!(
        text(&result).starts_with(
            "not_granted · 10 ms · 1 calls · person wait 0 ms\nError (not_granted): refused \"here\"\nError detail: {\"reason\":\"x\"}\n"
        ),
        "{}",
        text(&result)
    );
}

#[test]
fn content_errors_preserve_the_run_outcome_and_code() {
    let success = render("codemode:example", successful_run());
    assert!(success.get("isError").is_none());
    assert!(success.get("errorCode").is_none());
    let mut cancelled = successful_run();
    cancelled["status"] = "cancelled".into();
    cancelled.as_object_mut().unwrap().remove("value");
    let cancellation = render("codemode:example", cancelled);
    assert_eq!(cancellation["isError"], true);
    assert_eq!(cancellation["errorCode"], "cancelled");
    for (status, code, expected) in [
        (
            "budget_exhausted:js_cpu",
            "budget_exhausted:js_cpu",
            "budget_exhausted",
        ),
        (
            "budget_exhausted:tool_calls",
            "budget_exhausted:tool_calls",
            "budget_exhausted",
        ),
        ("failed", "script", "script"),
        ("cancelled", "cancelled", "cancelled"),
        ("not_granted", "not_granted", "not_granted"),
    ] {
        let mut run = successful_run();
        run["status"] = status.into();
        run["error"] = json!({"code":code,"message":"stopped"});
        run.as_object_mut().unwrap().remove("value");
        let result = render("codemode:example", run);
        assert_eq!(result["isError"], true, "{result}");
        assert_eq!(result["errorCode"], expected);
        assert_eq!(result["structuredContent"]["status"], status);
        assert_eq!(result["structuredContent"]["error"]["code"], code);
        if let Some(budget) = code.strip_prefix("budget_exhausted:") {
            assert_eq!(result["structuredContent"]["budget"], budget);
        }
    }
}

#[test]
fn a_provider_code_outside_the_grammar_keeps_the_reply_valid() {
    let long = "x-".repeat(MAX_RESULT_BYTES);
    for code in ["Not-Found", "RATE_LIMITED", "mcp.error", "", "a__b", &long] {
        let mut run = successful_run();
        run["status"] = "failed".into();
        run["error"] = json!({"code":code,"message":"echo (call 1) failed: refused"});
        run.as_object_mut().unwrap().remove("value");
        let result = render("codemode:example", run);
        checked_text(&result);
        assert_eq!(result["isError"], true);
        if code.len() > MAX_RESULT_BYTES {
            // No room is left for the code itself, so the short reply stands in.
            assert_eq!(result["errorCode"], "engine_error");
            continue;
        }
        assert_eq!(result["errorCode"], "provider_error");
        assert_eq!(result["structuredContent"]["error"]["code"], code);
        assert!(text(&result).contains(&format!("Error ({code}): echo (call 1) failed: refused")));
    }
}

#[test]
fn content_size_cap_marks_omissions_without_changing_success_or_failure() {
    for error in [None, Some("script")] {
        let mut run = successful_run();
        if let Some(code) = error {
            run["status"] = "failed".into();
            run["error"] = json!({"code":code,"message":"provider refused"});
        }
        // This detail is program-facing only; dropping it must not alter the
        // original model text or the outcome of a run that may have made writes.
        let detail = json!({"provider":"\u{0}λ".repeat(MAX_RESULT_BYTES)});
        let original_bytes = serialized_size(&detail);
        let text = text(&render("codemode:example", run.clone())).to_owned();
        run["detail"] = detail;
        let result = render("codemode:example", run);
        assert!(serialized_size(&result) < MAX_RESULT_BYTES);
        let decoded: ToolResult = serde_json::from_value(result.clone()).unwrap();
        validate(&decoded).unwrap();
        assert_eq!(
            result["content"][0]["text"],
            format!("{text}{STRUCTURED_OMITTED}")
        );
        let fields = &result["structuredContent"];
        assert_eq!(
            fields["detail"],
            json!({"omitted":true,"original_bytes":original_bytes})
        );
        assert_eq!(
            fields["status"],
            if error.is_some() {
                "failed"
            } else {
                "completed"
            }
        );
        assert_eq!(fields["termination_reason"], fields["status"]);
        assert_eq!(fields["run_id"], "codemode:example");
        assert_eq!(fields["duration_ms"], 10);
        assert_eq!(fields["call_count"], 1);
        assert_eq!(fields["person_wait_ms"], 0);
        assert_eq!(fields["value"], json!({"answer":42}));
        assert_eq!(result.get("errorCode").and_then(Value::as_str), error);
        if let Some(code) = error {
            assert_eq!(fields["error"]["code"], code);
        }
        assert_eq!(
            result.get("isError").and_then(Value::as_bool),
            error.map(|_| true)
        );
    }
}

#[test]
fn oversized_console_and_summaries_keep_the_console_end_and_mark_what_is_missing() {
    let mut run = successful_run();
    run["output"] = format!("{}last λ line\n", "\u{0}λ".repeat(MAX_RESULT_BYTES)).into();
    run["calls"][0]["tool"] = "λ".repeat(MAX_RESULT_BYTES).into();
    let result = render("codemode:example", run);
    assert!(serialized_size(&result) < MAX_RESULT_BYTES);
    let text = checked_text(&result);
    assert!(
        text.contains("[The start of the output is left out.]\n"),
        "{text}"
    );
    assert!(text.contains("last λ line\n"));
    assert!(text.contains("\n[The rest of this part is left out.]\n"));
    assert!(text.ends_with(STRUCTURED_OMITTED));
    assert_eq!(result["structuredContent"]["output"]["omitted"], true);
    assert_eq!(result["structuredContent"]["calls"]["omitted"], true);
    assert!(result.get("isError").is_none());
}

#[test]
fn running_reply_is_valid_content_with_no_error_flag() {
    let result = running("codemode:example", &[], None);
    let decoded: ToolResult = serde_json::from_value(result.clone()).unwrap();
    validate(&decoded).unwrap();
    assert_eq!(
        result["content"][0]["text"],
        "Still running: the program had not finished when this reply was due. When the program finishes, basal retains its final result for this call."
    );
    assert_eq!(
        result["structuredContent"],
        json!({"status":"running","run_id":"codemode:example"})
    );
    assert!(result.get("isError").is_none());
}

#[test]
fn running_reply_names_each_held_call_and_what_the_person_must_do() {
    let hold = |index, tool: &str, reason: Option<&str>| Hold {
        index,
        tool: tool.into(),
        reason: reason.map(str::to_owned),
        detail: None,
    };
    let result = running(
        "codemode:example",
        &[
            hold(1, "browser_use", Some("consent")),
            hold(2, "login", Some("login_handoff")),
            hold(4, "other", Some("site_review")),
            hold(5, "quiet", None),
        ],
        None,
    );
    let decoded: ToolResult = serde_json::from_value(result.clone()).unwrap();
    validate(&decoded).unwrap();
    assert_eq!(
        result["content"][0]["text"],
        "Waiting on the person: browser_use (call 2) needs their consent; login (call 3) needs them to sign in; other (call 5) is waiting on them (site_review); quiet (call 6) is waiting on them. The program resumes when they answer; a run waits on people for at most 10 minutes in total. When the program finishes, basal retains its final result for this call."
    );
    assert_eq!(
        result["structuredContent"],
        json!({"status":"running","run_id":"codemode:example"})
    );
    assert!(result.get("isError").is_none());
}

#[test]
fn held_running_reply_preserves_open_person_wait_reasons() {
    let caps = vec!["tool-result/v1".into(), "held-reply/v1".into()];
    for reason in ["consent", "login_handoff", "login_capture", "site_review"] {
        let result = running(
            "codemode:example",
            &[
                Hold {
                    index: 0,
                    tool: "quiet".into(),
                    reason: None,
                    detail: None,
                },
                Hold {
                    index: 1,
                    tool: "browser".into(),
                    reason: Some(reason.into()),
                    detail: None,
                },
                Hold {
                    index: 2,
                    tool: "other".into(),
                    reason: Some("later_person_action".into()),
                    detail: None,
                },
            ],
            Some(&caps),
        );
        assert_eq!(result["held"]["reason"], reason);
        let decoded: ToolResult = serde_json::from_value(result).unwrap();
        validate(&decoded).unwrap();
    }
}

#[test]
fn held_running_reply_carries_the_providers_detail_for_the_named_reason() {
    // The calling agent needs the consent card's ask id to tell the person
    // which card to answer, so the provider's held detail passes through
    // unchanged.
    let caps = vec!["tool-result/v1".into(), "held-reply/v1".into()];
    let detail =
        json!({"action":"read_state","ask_id":"el_1062","kind":"app_control","app":"Finder"});
    let result = running(
        "codemode:example",
        &[Hold {
            index: 0,
            tool: "computer_use".into(),
            reason: Some("consent".into()),
            detail: Some(detail.clone()),
        }],
        Some(&caps),
    );
    assert_eq!(result["held"], json!({"reason":"consent","detail":detail}));
    let decoded: ToolResult = serde_json::from_value(result).unwrap();
    validate(&decoded).unwrap();
}

#[test]
fn nested_refusal_details_are_bounded_without_omitting_the_error_code() {
    let mut run = successful_run();
    run["status"] = "not_granted".into();
    let detail = json!({"provider":"x".repeat(MAX_RESULT_BYTES)});
    let bytes = serialized_size(&detail);
    run["detail"] = detail.clone();
    run["error"] = json!({"code":"not_granted","message":"refused","detail":detail});
    let result = render("codemode:example", run);
    assert!(serialized_size(&result) < MAX_RESULT_BYTES);
    assert_eq!(result["isError"], true);
    assert_eq!(result["errorCode"], "not_granted");
    assert_eq!(result["structuredContent"]["error"]["code"], "not_granted");
    let marker = json!({"omitted":true,"original_bytes":bytes});
    assert_eq!(result["structuredContent"]["detail"], marker);
    assert_eq!(result["structuredContent"]["error"]["detail"], marker);
    assert!(
        result["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("\n[The rest of this part is left out.]\n")
    );
}

#[test]
fn a_long_error_is_shortened_in_the_text_and_whole_in_structured_content() {
    let mut run = successful_run();
    run["status"] = "failed".into();
    run.as_object_mut().unwrap().remove("value");
    let message = "x".repeat(2 * 1024 * 1024);
    run["error"] = json!({"code":"script","message":message});
    let result = render("codemode:example", run);
    let text = checked_text(&result);
    assert!(text.starts_with("failed · 10 ms · 1 calls · person wait 0 ms\nError (script): xxxx"));
    // Nothing that can be read on is missing, so no reading on is offered.
    assert!(!text.contains("Large result"));
    assert!(text.ends_with(&format!(
        "x\n[The rest of this part is left out.]\n\nOutput:\npartial\nλ\n{TABLE}echo | completed | false | 8\n"
    )));
    assert_eq!(result["errorCode"], "script");
    assert_eq!(result["structuredContent"]["error"]["message"], message);
    assert!(result["structuredContent"].get("partial").is_none());
    assert!(serialized_size(&result) < MAX_RESULT_BYTES);
}

#[test]
fn withdrawn_call_is_distinct_from_unsent_cancellation_in_text_and_structure() {
    let mut run = successful_run();
    run["status"] = json!("cancelled");
    run.as_object_mut().unwrap().remove("value");
    run["calls"] = json!([
        {"tool":"browser_use","outcome":"withdrawn","code":"withdrawn","waited_on_person":true,"duration_ms":120},
        {"tool":"queued","outcome":"cancelled","waited_on_person":false}
    ]);
    run["call_count"] = json!(2);
    let result = render("codemode:withdrawal", run);
    let decoded: ToolResult = serde_json::from_value(result.clone()).unwrap();
    validate(&decoded).unwrap();
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("browser_use | withdrawn | true | 120"),
        "{text}"
    );
    assert!(text.contains("queued | cancelled | false"), "{text}");
    assert_eq!(
        result["structuredContent"]["calls"][0]["outcome"],
        "withdrawn"
    );
    assert_eq!(
        result["structuredContent"]["calls"][1]["outcome"],
        "cancelled"
    );
}

/// The reply's text, after checking it with the contract's own counts.
fn checked_text(reply: &Value) -> String {
    use cortexkit_role_tool_provider::result::{
        MAX_MODEL_VISIBLE_BYTES, MAX_MODEL_VISIBLE_LINES, model_visible_bytes, model_visible_lines,
    };
    let decoded: ToolResult = serde_json::from_value(reply.clone()).unwrap();
    validate(&decoded).unwrap();
    assert!(model_visible_bytes(&decoded) <= MAX_MODEL_VISIBLE_BYTES);
    assert!(model_visible_lines(&decoded) <= MAX_MODEL_VISIBLE_LINES);
    text(reply).to_owned()
}

/// A run whose caller knows `run_id`, with no calls.
fn returned(value: Value, output: &str) -> Value {
    json!({"status":"completed","value":value,"output":output,"calls":[],"warnings":[],
        "duration_ms":10,"person_wait_ms":0,"call_count":0,"keyless":false,"read_on":true})
}

/// Reads from `offset` to the end, following each reply's own next offset.
fn read_to_end(run: &Value, mut offset: usize) -> (String, Vec<String>) {
    let mut whole = String::new();
    let mut lines = Vec::new();
    loop {
        let reply = large_result::read("codemode:example", run, offset as u64);
        assert!(Room::REPLY.holds(&reply));
        let (line, piece) = reply.split_once('\n').unwrap();
        assert!(!piece.is_empty());
        whole.push_str(piece);
        lines.push(line.to_owned());
        if line.ends_with("(end)") {
            return (whole, lines);
        }
        let call = line.split_once(". Read on: codemode(").unwrap().1;
        let call: Value = serde_json::from_str(call.strip_suffix(')').unwrap()).unwrap();
        assert_eq!(call["run_id"], "codemode:example");
        offset = usize::try_from(call["offset"].as_u64().unwrap()).unwrap();
    }
}

#[test]
fn a_result_that_does_not_fit_completes_and_names_its_size_and_offset() {
    let array = json!((0..9_000).map(|n| format!("item-{n}")).collect::<Vec<_>>());
    let lines = "short line\n".repeat(5_000);
    let indented = json!({"text":"x".repeat(39_900)});
    for (value, output, readable) in [
        (json!("x".repeat(60_000)), "", "x".repeat(60_000)),
        // Too long to indent, so the readable text is compact.
        (array.clone(), "", array.to_string()),
        (json!(lines), "", lines),
        // Small enough to stay indented beside a console that doesn't fit.
        (
            indented.clone(),
            "y\n",
            serde_json::to_string_pretty(&indented).unwrap(),
        ),
    ] {
        let output = output.repeat(10_000);
        let run = returned(value.clone(), &output);
        let reply = render("codemode:example", run.clone());
        let text = checked_text(&reply);
        assert!(reply.get("isError").is_none());
        assert!(reply.get("errorCode").is_none());
        let fields = &reply["structuredContent"];
        assert_eq!(fields["status"], "completed");
        assert_eq!(fields["value"], value);
        assert_eq!(fields["output"], output);
        assert_eq!(fields["partial"], true);
        assert!(fields.get("error").is_none());
        assert!(fields.get("value_head").is_none());
        assert!(fields.get("read_on").is_none());

        let whole = if output.is_empty() {
            readable.clone()
        } else {
            format!("{readable}\n\nOutput:\n{output}")
        };
        let mut parts = text.splitn(3, '\n');
        assert_eq!(
            parts.next().unwrap(),
            "completed · 10 ms · 0 calls · person wait 0 ms"
        );
        let line = parts.next().unwrap();
        let shown = line.split_once("\"offset\":").unwrap().1;
        let shown: usize = shown.split_once('}').unwrap().0.parse().unwrap();
        assert!(shown > 20_000, "{line}");
        assert_eq!(
            line,
            format!(
                "Large result: {} bytes, the first {} are shown. Read on from any byte for 24 hours: codemode({{\"run_id\":\"codemode:example\",\"offset\":{shown}}})",
                basal_core::codemode::grouped(whole.len() as u64),
                basal_core::codemode::grouped(shown as u64),
            )
        );
        let cut = if shown < readable.len() { ", cut" } else { "" };
        assert!(
            parts
                .next()
                .unwrap()
                .starts_with(&format!("\nReturn value{cut}:\n{}", &whole[..shown]))
        );
        let (rest, _) = read_to_end(&run, shown);
        assert_eq!(rest, whole[shown..]);
    }
}

#[test]
fn reading_on_returns_the_whole_text_byte_for_byte() {
    // Four-byte characters behind one odd byte put the byte limit inside a
    // character in every piece.
    let value = format!("a{}\n", "😀".repeat(40_000));
    let output = format!("λ{}", "→ line\n".repeat(7_000));
    let run = returned(json!(value), &output);
    let expected = format!("{value}\nOutput:\n{output}");
    let (whole, lines) = read_to_end(&run, 0);
    assert_eq!(whole, expected);
    assert_eq!(whole.len(), expected.len());
    assert!(lines.len() > 4, "{lines:?}");
    assert!(lines[0].starts_with("Bytes 0 to 5"));
    let total = basal_core::codemode::grouped(expected.len() as u64);
    assert!(
        lines
            .last()
            .unwrap()
            .ends_with(&format!(" of {total} (end)"))
    );

    // Every offset inside a character reads from that character's start.
    for offset in 1..=4 {
        let piece = large_result::read("codemode:example", &run, offset);
        let (line, piece) = piece.split_once('\n').unwrap();
        assert!(line.starts_with("Bytes 1 to "), "{line}");
        assert!(expected[1..].starts_with(piece));
    }
    for offset in [expected.len() as u64, u64::MAX] {
        assert_eq!(
            large_result::read("codemode:example", &run, offset),
            format!("The end is reached: the text has {total} bytes.\n")
        );
    }
}

#[test]
fn large_json_that_fits_without_indentation_is_shown_whole() {
    let value = json!((0..9_000).collect::<Vec<_>>());
    assert!(value.to_string().len() < 50_000);
    let reply = render("codemode:example", returned(value.clone(), ""));
    assert_eq!(
        checked_text(&reply),
        format!("completed · 10 ms · 0 calls · person wait 0 ms\n\nReturn value:\n{value}\n")
    );
    assert!(reply["structuredContent"].get("partial").is_none());
}

#[test]
fn a_cut_value_leaves_the_console_calls_and_warnings_visible() {
    let mut run = returned(
        json!("v".repeat(200_000)),
        &format!("{}the last console line\n", "early\n".repeat(3_000)),
    );
    run["calls"] = json!([
        call_row("read", "ok", false, 8),
        call_row("write", "error", false, 9)
    ]);
    run["warnings"] = json!([{"code":"unhandled_rejection","message":"nobody awaited this"}]);
    run["budgets"] = json!({"model_cost_usd":{"limit":0.5,"spent":0.1,"remaining":0.4}});
    let text = checked_text(&render("codemode:example", run));
    let mut at = 0;
    for part in [
        "completed · ",
        "Large result: ",
        "Model-call dollars: $0.1",
        "\nReturn value, cut:\nvvvv",
        "\nOutput:\n[The start of the output is left out.]\n",
        "the last console line\n",
        "write | error | false | 9\n",
        "Warning: nobody awaited this\n",
    ] {
        at += text[at..]
            .find(part)
            .unwrap_or_else(|| panic!("missing {part:?}"));
    }
}

#[test]
fn many_failed_calls_and_long_warnings_share_their_part_of_a_cut_reply() {
    let mut run = returned(json!("v".repeat(200_000)), "");
    run["calls"] = vec![call_row("write", "error", false, 9); 200].into();
    run["warnings"] = json!([{"message":format!("first warning {}", "w".repeat(20_000))}]);
    let text = checked_text(&render("codemode:example", run));
    assert!(text.contains("write | error | false | 9\n"));
    assert!(text.contains("\nWarning: first warning www"));
    assert_eq!(
        text.matches("[The rest of this part is left out.]\n")
            .count(),
        2
    );
    let calls_and_warnings = &text[text.find("\nTool | Outcome").unwrap()..];
    assert!(calls_and_warnings.len() <= 4 * 1024);
    assert!(calls_and_warnings.lines().count() <= 80);
}

#[test]
fn a_caller_with_an_earlier_definition_is_not_offered_reading_on() {
    let mut run = returned(json!("x".repeat(93_411)), "");
    run.as_object_mut().unwrap().remove("read_on");
    let text = checked_text(&render("codemode:example", run));
    let line = text.lines().nth(1).unwrap();
    assert!(
        line.starts_with("Large result: 93,411 bytes, the first "),
        "{line}"
    );
    assert!(
        line.ends_with(" are shown. Return less to see it whole."),
        "{line}"
    );
    assert!(!text.contains("run_id"));
}

#[test]
fn a_console_that_does_not_fit_is_cut_without_a_value_and_after_a_failure() {
    let output = format!("{}last\n", "0123456789\n".repeat(5_000));
    let mut failed = returned(json!(null), &output);
    failed["status"] = "failed".into();
    failed["error"] = json!({"code":"script","message":"stopped"});
    failed.as_object_mut().unwrap().remove("value");
    for run in [returned(json!(null), &output), failed] {
        let reply = render("codemode:example", run.clone());
        let text = checked_text(&reply);
        let line = text.lines().nth(1).unwrap();
        assert!(
            line.starts_with("Large result: 55,013 bytes, the last "),
            "{line}"
        );
        assert!(line.contains("\"offset\":0"), "{line}");
        assert!(text.contains("\nlast\n"));
        assert_eq!(reply["isError"] == true, run["status"] == "failed");
        assert_eq!(read_to_end(&run, 0).0, format!("Output:\n{output}"));
    }
}

#[test]
fn a_result_that_was_not_kept_is_a_success_that_says_so_in_every_reply() {
    const SENTENCE: &str = "The program finished and its tool calls ran. Its result has 2,955,615 bytes; results over 1 MiB are not kept, so return less to see it.\n";
    let mut run = returned(json!(null), "console\n");
    run.as_object_mut().unwrap().remove("value");
    run["warnings"] =
        json!([{"code":"result_not_kept","bytes":2_955_615,"message":SENTENCE.trim_end()}]);
    let reply = render("codemode:example", run.clone());
    assert_eq!(
        checked_text(&reply),
        format!("completed · 10 ms · 0 calls · person wait 0 ms\n{SENTENCE}\nOutput:\nconsole\n")
    );
    assert!(reply.get("isError").is_none());
    assert!(reply.get("errorCode").is_none());
    let fields = &reply["structuredContent"];
    assert_eq!(fields["status"], "completed");
    assert_eq!(fields["partial"], true);
    assert_eq!(
        fields["value"],
        json!({"omitted":true,"original_bytes":2_955_615})
    );
    assert_eq!(fields["warnings"], run["warnings"]);
    assert_eq!(
        large_result::read("codemode:example", &run, 0),
        format!("{SENTENCE}Bytes 0 to 16 of 16 (end)\nOutput:\nconsole\n")
    );
    run["output"] = "".into();
    assert_eq!(large_result::read("codemode:example", &run, 0), SENTENCE);
    // With a console that doesn't fit either, both lines lead.
    run["output"] = "line\n".repeat(20_000).into();
    let text = checked_text(&render("codemode:example", run));
    assert!(
        text.starts_with(&format!(
            "completed · 10 ms · 0 calls · person wait 0 ms\n{SENTENCE}Large result: 100,008 bytes, the last "
        )),
        "{text}"
    );
}

#[test]
fn a_provider_reason_never_makes_a_running_reply_too_long() {
    let result = running(
        "codemode:example",
        &[Hold {
            index: 0,
            tool: "browser".into(),
            reason: Some("r".repeat(100_000)),
            detail: None,
        }],
        None,
    );
    assert!(checked_text(&result).starts_with("Waiting on the person: browser (call 1)"));
}
