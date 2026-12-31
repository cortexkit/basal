use serde_json::{Value, json};

use super::FlowListText;

const HASH: &str = "c9731d419ce0771c0123456789abcdef0123456789abcdef0123456789abcdef0123";

fn summary(action: &str, result: &Value) -> String {
    super::summary(action, result, &FlowListText::default(), false)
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
fn install_groups_identical_captured_runs_and_omits_empty_warnings() {
    let result = install(schedule(
        (0..10)
            .map(|id| captured_run(id, "prefrontal", "board.read"))
            .collect(),
    ));
    assert_eq!(
        summary("install", &result),
        format!(
            "Install requested for board-hygiene v15. The approval card is waiting in Alfonso (card:board-hygiene:v15:{HASH}).\n\
         Code hash (full): {HASH}.\n\
         Dry run, nothing was called or sent: 10 of the 288 runs due in the last 24 h were tried, because one dry run tries only a few.\n\
         10 runs: stopped at prefrontal board.read, because a dry run doesn't make that call. What comes after it is untested."
        )
    );
}

#[test]
fn dry_run_lists_distinct_outcomes_with_counts_and_does_not_hide_real_errors() {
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
        "Preview for board-hygiene v15.\n\
         Dry run, nothing was called or sent: 7 of the 288 runs due in the last 24 h were tried, because one dry run tries only a few.\n\
         2 runs: stopped at prefrontal board.read, because a dry run doesn't make that call. What comes after it is untested.\n\
         1 run: stopped at other-module items.read, because a dry run doesn't make that call. What comes after it is untested.\n\
         2 runs: succeeded; 0 calls.\n\
         1 run: failed (script): TypeError: real failure after catching capture; 1 call: 1 captured prefrontal board.read (not executed); what comes after a call that wasn't executed is untested.\n\
         1 run: not admitted: Coalesced."
    );
}

#[test]
fn event_trigger_dry_run_explains_why_nothing_was_replayed() {
    assert_eq!(
        summary("dry_run", &events()),
        "Preview for board-hygiene v15.\n\
         Dry run, nothing was called or sent: it starts on events, so there was no run to try. The action dry_run with a sample trigger tries one."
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
        "Preview for board-hygiene v15.\n\
         Dry run, nothing was called or sent: it starts on events, so there was no run to try. The action dry_run with a sample trigger tries one.\n\
         Warning: private_text_with_outbound_op; mail send: the flow reads private text and holds an op that can send data out\n\
         Warning: protected_root; ~/Documents/notes: On macOS, the first access to ~/Documents asks the operator for permission.\n\
         Warning: protected_root; ~/Documents/notes: On Windows, writes under ~/Documents are blocked while Controlled Folder Access is on."
    );
}

#[test]
fn outcome_limit_reports_how_many_runs_were_omitted() {
    let runs = (0..8)
        .flat_map(|id| vec![captured_run(id, "module", &format!("read-{id}")); 2])
        .collect();
    let text = summary("install", &install(schedule(runs)));
    assert_eq!(
        text.lines()
            .filter(|line| line.starts_with("2 runs:"))
            .count(),
        5
    );
    assert!(
        text.ends_with("6 more runs across 3 other outcomes; see structuredContent for details.")
    );
}

#[test]
fn lower_bound_schedule_count_is_not_reported_as_exact() {
    let mut report = schedule(vec![]);
    report["window"]["due_times_in_window"] = json!(20_000);
    report["window"]["due_times_is_lower_bound"] = json!(true);
    assert!(summary("install", &install(report)).ends_with(
        "Dry run, nothing was called or sent: 0 of at least 20000 runs due in the last 24 h were tried, because one dry run tries only a few."));
}

#[test]
fn no_due_runs_and_uncapped_window_are_explicit() {
    let mut report = schedule(vec![]);
    report["window"]["due_times_in_window"] = json!(0);
    report["window"]["capped"] = json!(false);
    assert!(
        summary("install", &install(report))
            .ends_with("Dry run, nothing was called or sent: no run was due in the last 24 h.")
    );
}

#[test]
fn preview_names_sample_trigger_and_state_reset_without_dumping_result() {
    let result = json!({"flow_id":"watch", "version":2, "state_reset":true,"warnings":[],
        "summary":{"mode":"capture","window":{"kind":"synthetic"},"partial":false,"warnings":[],
            "runs":[{"state":"succeeded","result":{"private":"not agent-facing"},"calls":[],"calls_total":0,"partial":false}]}});
    assert_eq!(
        summary("dry_run", &result),
        "Preview for watch v2.\n\
         Dry run, nothing was called or sent: 1 run with the sample trigger was tried.\n\
         1 run: succeeded; 0 calls.\n\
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
        format!(
            "Install requested for board-hygiene v15. Approved by install policy; no approval card is needed.\n\
         Code hash (full): {HASH}.\n\
         Dry run could not be completed: worker unavailable"
        )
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
            "The person declined this version, so it never runs. If they want it now, raise the version and install it again.",
        ),
        (
            "approved",
            json!({"kind":"card"}),
            "Already approved; no new card is needed.",
        ),
    ] {
        let mut result = install(json!({"error":"worker unavailable"}));
        result["state"] = json!(state);
        if !approval.is_null() {
            result["approval"] = approval;
        }
        assert!(result["card_id"].is_string());
        assert_eq!(
            summary("install", &result).lines().next().unwrap(),
            format!("Install requested for board-hygiene v15. {words}")
        );
    }
}

#[test]
fn install_of_a_removed_flow_says_why_the_card_was_filed() {
    let mut result = install(json!({"error":"worker unavailable"}));
    result["note"] = json!(crate::ops::REMOVED_BEFORE_NOTE);
    assert_eq!(
        summary("install", &result).lines().next().unwrap(),
        format!(
            "Install requested for board-hygiene v15. The approval card is waiting in Alfonso (card:board-hygiene:v15:{HASH}). \
             The operator removed this automation before, so it runs again only if they approve this card. Don't install it under another id."
        )
    );
}

#[test]
fn remaining_actions_have_plain_text_instead_of_json() {
    for (action, result, expected) in [
        (
            "enable",
            json!({"flow_id":"watch","state":"enabled","changed":true}),
            "watch: enabled.",
        ),
        (
            "disable",
            json!({"flow_id":"watch","state":"disabled","changed":false}),
            "watch: disabled (unchanged).",
        ),
        (
            "instantiate",
            json!({"flow_id":"watch/a","template":"watch","version":2,"new":true,"expires_at":0,"params":{"secret":"not printed"}}),
            "Instance watch/a created from watch v2; expires 1970-01-01T00:00:00Z.",
        ),
        (
            "instantiate",
            json!({"flow_id":"watch/a","template":"watch","version":2,"new":false,"expires_at":0}),
            "Instance watch/a extended from watch v2; expires 1970-01-01T00:00:00Z.",
        ),
        (
            "end",
            json!({"flow_id":"watch/a","ended":true}),
            "Instance watch/a: ended.",
        ),
        (
            "end",
            json!({"flow_id":"watch/a","ended":false}),
            "Instance watch/a: already ended.",
        ),
        ("list", json!({"flows":[]}), "No flows."),
        (
            "list",
            json!({"flows":[
                {"flow_id":"watch","state":"enabled","approved_version":2,"last_run":{"run_id":"run-1","state":"failed","ended_at":0}},
                {"flow_id":"pending","state":"pending","approved_version":null,"last_run":null}
            ]}),
            "watch: enabled; approved version 2; last run failed (run-1) at 1970-01-01T00:00:00Z\npending: pending; approved version none; last run none",
        ),
        (
            "list",
            json!({"flows":[
                {"flow_id":"alerts","state":"enabled","approved_version":3,"last_run":{"run_id":"run-9","state":"failed","ended_at":0,"error_kind":"script","error":"HostError: target $audience is not in audience"}},
                {"flow_id":"quiet","state":"enabled","approved_version":1,"last_run":{"run_id":"run-2","state":"succeeded","ended_at":0}}
            ]}),
            "alerts: enabled; approved version 3; last run failed (run-9) at 1970-01-01T00:00:00Z; script: HostError: target $audience is not in audience\nquiet: enabled; approved version 1; last run succeeded (run-2) at 1970-01-01T00:00:00Z",
        ),
    ] {
        assert_eq!(summary(action, &result), expected, "{action}");
    }
}

#[test]
fn list_names_a_template_instance_and_its_params() {
    let result = json!({"flows":[{"flow_id":"module-cpu-watch_692ccdc476a8e0ab","state":"enabled","approved_version":2,"last_run":null,"template":"module-cpu-watch","params":{"module":"thalamus-harness"}}]});
    assert_eq!(
        summary("list", &result),
        "module-cpu-watch_692ccdc476a8e0ab: enabled; approved version 2; template module-cpu-watch with params {\"module\":\"thalamus-harness\"}; last run none"
    );
}

#[test]
fn a_copy_that_its_persona_brings_shows_its_values_and_how_to_change_them() {
    let text = FlowListText {
        settable: [(
            "check-in-1".to_owned(),
            crate::ops::SettableCopy {
                template: "check-in".into(),
                values: json!({"at":"0 9 * * 1-5"}),
            },
        )]
        .into(),
        ..FlowListText::default()
    };
    let result = json!({"flows":[{"flow_id":"check-in-1","state":"enabled","approved_version":4,"last_run":null}]});
    assert_eq!(
        super::summary("list", &result, &text, false),
        "check-in-1: enabled; approved version 4; template check-in with params {\"at\":\"0 9 * * 1-5\"}; last run none. To change its params, such as its time, instantiate template check-in with the new ones and omit expires_in; a param you leave out gets its default"
    );

    let mut set = json!({"flow_id":"check-in-1","template":"check-in","version":4,"new":false,
        "params":{"at":"30 7 * * 6","zone":"UTC"},"expires_at":null,"next_fire_at_ms":0});
    let line = "Your copy check-in-1 of check-in v4 now has params {\"at\":\"30 7 * * 6\",\"zone\":\"UTC\"}; it came with your persona or an ability and has no end";
    assert_eq!(
        super::summary("instantiate", &set, &FlowListText::default(), true),
        format!("{line}; next run 1970-01-01T00:00:00Z.")
    );
    set["next_fire_at_ms"] = Value::Null;
    assert_eq!(
        super::summary("instantiate", &set, &FlowListText::default(), true),
        format!("{line}.")
    );
    assert_eq!(
        summary("instantiate", &set),
        "Instance check-in-1 kept from check-in v4; runs until stopped."
    );
}

#[test]
fn list_shortens_long_template_params_and_flattens_newlines() {
    let note = format!("remind\n{}", "é".repeat(493));
    let result = json!({"flows":[{
        "flow_id":"remind-at_live","state":"enabled","approved_version":1,
        "last_run":null,"template":"remind-at",
        "params":{"note":note,"at":"2099-01-01T00:00:00Z"}
    }]});
    assert_eq!(
        summary("list", &result),
        format!(
            "remind-at_live: enabled; approved version 1; template remind-at with params {{\"at\":\"2099-01-01T00:00:00Z\",\"note\":\"remind {}…\"}}; last run none",
            "é".repeat(73)
        )
    );
}

#[test]
fn list_names_temporary_install_holds_without_hiding_enable_state() {
    for (reason, display) in [
        ("catalog_status_stale", "catalog status stale"),
        ("ability_setup_pending", "ability_setup_pending"),
        ("ability_permission_denied", "ability_permission_denied"),
        ("future_reason", "future_reason"),
    ] {
        let result = json!({"flows":[{"flow_id":"watch","state":"enabled","approved_version":2,"last_run":null,"install_hold":{"reason":reason}}]});
        assert_eq!(
            summary("list", &result),
            format!("watch: enabled; held: {display}; approved version 2; last run none")
        );
    }
}

#[test]
fn lists_why_an_automation_returned_without_data_is_paused() {
    let reason = "This Fonso was on another computer and came back without the newer data. This automation may already have run there. Resume it if it should run here.";
    let result = json!({"flows":[{
        "flow_id":"returned","state":"disabled","approved_version":1,
        "disabled":{"by":"operator","reason":reason,"causes":[{"code":"returned_without_data","group":"settings"}]}
    }]});
    assert_eq!(
        summary("list", &result),
        format!("returned: disabled; approved version 1; last run none. {reason}")
    );
}

#[test]
fn lists_why_a_backup_restore_paused_an_automation() {
    let reason = "This automation was brought back from a backup and stays off until it's resumed.";
    let result = json!({"flows":[{
        "flow_id":"restored","state":"disabled","approved_version":1,
        "disabled":{"by":"restore","reason":reason,"code":"restored"}
    }]});
    assert_eq!(
        summary("list", &result),
        format!("restored: disabled; approved version 1; last run none. {reason}")
    );
}

#[test]
fn list_says_why_a_flow_that_came_with_a_move_waits() {
    let why = "It came along when its Fonso moved here and doesn't run yet, because the person declined its approval card. If they want it after all, its Fonso has to install a new version of it.";
    let text = FlowListText {
        waiting: [("watch".to_owned(), why.to_owned())].into(),
        ..FlowListText::default()
    };
    let list = |reason: &str| {
        let result = json!({"flows":[{"flow_id":"watch","state":"unapproved","approved_version":null,"last_run":null,
            "disabled":{"by":"owner","reason":reason,"at":1}}]});
        super::summary("list", &result, &text, false)
    };
    let line = list("too loud");
    assert!(!line.contains("moved"), "the person's own stop: {line}");
    assert_eq!(list(why), format!("{line}. {}", why.trim_end_matches('.')));
}

#[test]
fn successful_runs_still_show_captured_and_refused_call_outcomes() {
    let mut run = captured_run(0, "prefrontal", "board.read");
    run["state"] = json!("succeeded");
    run["error"] = Value::Null;
    run["calls_total"] = json!(4);
    for position in 1..4 {
        run["calls"].as_array_mut().unwrap().push(json!({"position":position,"kind":"op","module":"mail","op":"send","action":"refused","outcome":{"rejected":"denied"}}));
    }
    let result = json!({"flow_id":"board-hygiene","version":15,"state_reset":false,"warnings":[],
        "summary":schedule(vec![run])});
    assert!(summary("dry_run", &result).ends_with(
        "1 run: succeeded; 4 calls: 1 captured prefrontal board.read (not executed), 3 refused mail send (rejected: denied); what comes after a call that wasn't executed is untested."));
}
