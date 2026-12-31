use serde_json::{Value, json};

use super::InstallText;

const HASH: &str = "c9731d419ce0771c0123456789abcdef0123456789abcdef0123456789abcdef0123";

fn summary(action: &str, result: &Value) -> String {
    render(action, result, false, &InstallText::default())
}

fn render(action: &str, result: &Value, persona: bool, install: &InstallText) -> String {
    super::summary(
        action,
        result,
        persona,
        install,
        0,
        &jiff::tz::TimeZone::UTC,
    )
}

fn captured_run(id: usize, module: &str, op: &str) -> Value {
    json!({
        "run_id": format!("run-{id}"),
        "trigger_id": format!("schedule-{id}"),
        "trigger": {"kind":"schedule", "due":format!("2026-01-01T00:{id:02}:00Z")},
        "state":"failed", "partial":true,
        "error":{"kind":"script", "detail":"HostError: captured by a dry run: not executed\n    at <eval>"},
        "calls_total":1,
        "calls":[{"position":0,"kind":"op","module":module,"op":op,
            "args":{"different_per_run":id},"action":"captured","partial":false,
            "outcome":{"rejected":"captured"}}]
    })
}

fn schedule(runs: Vec<Value>) -> Value {
    json!({
        "mode":"capture", "partial":runs.iter().any(|run| run["partial"] == true),
        "window":{"kind":"schedule", "requested":{"from":"2026-01-01T00:00:00Z", "to":"2026-01-02T00:00:00Z"},
            "due_times_in_window":288, "due_times_is_lower_bound":false,
            "replayed":runs.len(),"capped":true},
        "warnings":[], "runs":runs
    })
}

fn install(report: Value) -> Value {
    json!({"flow_id":"board-hygiene", "version":15, "code_hash":HASH,
        "card_id":format!("card:board-hygiene:v15:{HASH}"), "state":"pending",
        "warnings":[],"dry_run":report})
}

fn events() -> Value {
    json!({"flow_id":"board-hygiene","version":15,"state_reset":false,"warnings":[],
        "summary":{"mode":"capture","partial":false,"warnings":[],"runs":[],
            "window":{"kind":"events","covered":null,"note":"event replay needs the event plane; no events were replayed"}}})
}

#[test]
fn install_omits_expected_capture_stops() {
    let result = install(schedule(
        (0..10)
            .map(|id| captured_run(id, "prefrontal", "board.read"))
            .collect(),
    ));
    assert_eq!(
        summary("install", &result),
        "board-hygiene v15 waits for the person's approval."
    );
}

#[test]
fn dry_run_reports_replay_coverage_and_distinct_problems() {
    let mut failed = captured_run(9, "prefrontal", "board.read");
    failed["error"]["detail"] = json!("TypeError: real failure after catching capture");
    let result = json!({"flow_id":"board-hygiene", "version":15,"state_reset":false,"warnings":[],
    "summary":schedule(vec![
        captured_run(0, "prefrontal", "board.read"),
        captured_run(1, "prefrontal", "board.read"),
        captured_run(2, "other-module", "items.read"),
        json!({"state":"succeeded","calls":[],"calls_total":0,"partial":false}),
        json!({"state":"succeeded","calls":[],"calls_total":0,"partial":false}),
        failed,
        json!({"admission":"Coalesced"})
    ])});
    assert_eq!(
        summary("dry_run", &result),
        "Tried 7 of 288 due runs.\n\
         Stopped at prefrontal board.read (not sent).\n\
         Stopped at other-module items.read (not sent).\n\
         Failed: TypeError: real failure after catching capture\n\
         Couldn't start a run: Coalesced.\n\
         Calls that weren't sent may leave later steps untested."
    );
}

#[test]
fn event_trigger_dry_run_explains_why_nothing_was_replayed() {
    assert_eq!(
        summary("dry_run", &events()),
        "No events replayed. Supply a sample trigger to try a run."
    );
}

#[test]
fn warnings_are_plain_lines_with_context_and_duplicates_are_omitted() {
    let mut result = events();
    result["warnings"] = json!([
        {"kind":"private_text_with_outbound_op", "module":"mail", "op":"send", "text":"the flow reads private text and holds an op that can send data out"},
        {"kind":"protected_root", "path":"~/Documents/notes", "text":"On macOS, the first access to ~/Documents asks the operator for permission.\nOn Windows, writes under ~/Documents are blocked while Controlled Folder Access is on."}
    ]);
    result["summary"]["warnings"] = result["warnings"].clone();
    assert_eq!(
        summary("dry_run", &result),
        "No events replayed. Supply a sample trigger to try a run.\n\
         Warning: mail send: the flow reads private text and holds an op that can send data out\n\
         Warning: ~/Documents/notes: On macOS, the first access to ~/Documents asks the operator for permission.\n\
         Warning: ~/Documents/notes: On Windows, writes under ~/Documents are blocked while Controlled Folder Access is on."
    );
}

#[test]
fn outcome_limit_reports_how_many_runs_were_omitted() {
    let runs = (0..8)
        .flat_map(|id| vec![captured_run(id, "module", &format!("read-{id}")); 2])
        .collect();
    let text = summary("dry_run", &json!({"summary": schedule(runs)}));
    assert_eq!(
        text.lines()
            .filter(|line| line.starts_with("Stopped at"))
            .count(),
        5
    );
    assert!(text.contains("3 more problems in the structured result."));
}

#[test]
fn lower_bound_schedule_count_is_not_reported_as_exact() {
    let mut report = schedule(vec![json!({"state":"succeeded"})]);
    report["window"]["due_times_in_window"] = json!(20_000);
    report["window"]["due_times_is_lower_bound"] = json!(true);
    assert_eq!(
        summary("dry_run", &json!({"summary":report})),
        "Tried 1 of at least 20000 due runs. No errors."
    );
}

#[test]
fn no_due_runs_and_uncapped_window_are_explicit() {
    let mut report = schedule(vec![]);
    report["window"]["due_times_in_window"] = json!(0);
    report["window"]["capped"] = json!(false);
    assert_eq!(
        summary("dry_run", &json!({"summary":report})),
        "No run was due in the last 24 h."
    );
}

#[test]
fn preview_reports_state_reset_without_dumping_input_or_result() {
    let result = json!({"flow_id":"watch", "version":2, "state_reset":true,"warnings":[],
        "summary":{"mode":"capture","window":{"kind":"synthetic"},"partial":false,"warnings":[],
            "runs":[{"state":"succeeded","result":{"private":"not agent-facing"},"calls":[],"calls_total":0,"partial":false}]}});
    assert_eq!(
        summary("dry_run", &result),
        "Tried 1 run. No errors.\n\
         The declared state epoch changed; a live run would reset state. This preview did not clear it."
    );
}

#[test]
fn install_failure_and_policy_approval_have_plain_text() {
    let mut result = install(json!({"error":"worker unavailable"}));
    result["state"] = json!("approved");
    result["card_id"] = Value::Null;
    result["approval"] = json!({"kind":"policy"});
    assert_eq!(
        summary("install", &result),
        "board-hygiene v15 is on.\nDry run failed: worker unavailable"
    );
}

/// Both replies still name the card that was answered, as `flow.install` does
/// when an agent submits the same version again.
#[test]
fn a_repeated_install_speaks_of_no_waiting_card_once_it_was_answered() {
    for (state, approval, words) in [
        (
            "declined",
            Value::Null,
            "The person declined board-hygiene v15. Install a new version to ask again.",
        ),
        (
            "approved",
            json!({"kind":"card"}),
            "board-hygiene v15 unchanged.",
        ),
    ] {
        let mut result = install(json!({"error":"worker unavailable"}));
        result["state"] = json!(state);
        result["new"] = json!(false);
        if !approval.is_null() {
            result["approval"] = approval;
        }
        assert!(result["card_id"].is_string());
        assert_eq!(summary("install", &result).lines().next().unwrap(), words);
    }
}

#[test]
fn install_of_a_removed_flow_says_why_the_card_was_filed() {
    let mut result = install(json!({"error":"worker unavailable"}));
    result["note"] = json!(crate::ops::REMOVED_BEFORE_NOTE);
    assert_eq!(
        summary("install", &result).lines().next().unwrap(),
        "board-hygiene v15 waits for the person's approval. They removed it before."
    );
}

#[test]
fn remaining_actions_have_plain_text_instead_of_json() {
    for (action, result, expected) in [
        (
            "enable",
            json!({"flow_id":"watch","state":"enabled","changed":true}),
            "watch is on.",
        ),
        (
            "disable",
            json!({"flow_id":"watch","state":"disabled","changed":false}),
            "watch is already off.",
        ),
        (
            "instantiate",
            json!({"flow_id":"watch/a","template":"watch","version":2,"new":true,"expires_at":0,"params":{"secret":"not printed"}}),
            "watch/a is on. Ends today at 00:00 (UTC).",
        ),
        (
            "instantiate",
            json!({"flow_id":"watch/a","template":"watch","version":2,"new":false,"expires_at":0}),
            "watch/a is on. Ends today at 00:00 (UTC).",
        ),
        (
            "end",
            json!({"flow_id":"watch/a","ended":true}),
            "watch/a ended.",
        ),
        (
            "end",
            json!({"flow_id":"watch/a","ended":false}),
            "watch/a already ended.",
        ),
    ] {
        assert_eq!(summary(action, &result), expected, "{action}");
    }
}

#[test]
fn setting_the_values_of_a_copy_that_its_persona_brings_is_an_update() {
    let mut set = json!({"flow_id":"check-in-1","template":"check-in","version":4,"new":false,
        "params":{"at":"30 7 * * 6","zone":"UTC"},"expires_at":null,"next_fire_at_ms":0});
    let updated = |set: &Value| render("instantiate", set, true, &InstallText::default());
    assert_eq!(
        updated(&set),
        "Updated check-in-1 (from your persona or an ability). Next run: today at 00:00 (UTC)."
    );
    set["next_fire_at_ms"] = Value::Null;
    assert_eq!(
        updated(&set),
        "Updated check-in-1 (from your persona or an ability)."
    );
    assert_eq!(
        summary("instantiate", &set),
        "check-in-1 is on. Runs until stopped."
    );
}

#[test]
fn successful_runs_still_report_refused_calls_without_repeating_them() {
    let mut run = captured_run(0, "prefrontal", "board.read");
    run["state"] = json!("succeeded");
    run["error"] = Value::Null;
    run["calls_total"] = json!(4);
    for position in 1..4 {
        run["calls"].as_array_mut().unwrap().push(json!({"position":position,"kind":"op","module":"mail","op":"send","action":"refused","outcome":{"rejected":"denied"}}));
    }
    let result = json!({"flow_id":"board-hygiene","version":15,"state_reset":false,"warnings":[],
        "summary":schedule(vec![run])});
    assert!(summary("dry_run", &result).contains("\nmail send refused: denied.\n"));
    let installed = install(result["summary"].clone());
    assert!(summary("install", &installed).ends_with("mail send refused: denied."));
}
