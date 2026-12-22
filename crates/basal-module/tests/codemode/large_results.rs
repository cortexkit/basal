//! Results too large for one reply, through the real worker and store.

use super::*;
use cortexkit_role_tool_provider::call::SchemaPin;
use cortexkit_role_tool_provider::result::{
    MAX_MODEL_VISIBLE_BYTES, MAX_MODEL_VISIBLE_LINES, ToolResult, model_visible_bytes,
    model_visible_lines,
};
use subc_protocol::ErrorBody;

const WAIT: Duration = Duration::from_secs(180);

/// The reply's text, after checking it with the contract's own counts.
fn text(reply: &Value) -> &str {
    let decoded: ToolResult = serde_json::from_value(reply.clone()).unwrap();
    assert!(model_visible_bytes(&decoded) <= MAX_MODEL_VISIBLE_BYTES);
    assert!(model_visible_lines(&decoded) <= MAX_MODEL_VISIBLE_LINES);
    reply["content"][0]["text"].as_str().unwrap()
}

fn request(rig: &Rig, context: &Context, arguments: Value) -> Result<Value, ErrorBody> {
    rig.fixture.module.handle_tool(
        context,
        ToolCallRequest::new("codemode", arguments),
        Duration::ZERO,
    )
}

/// The arguments of the call a reply tells the model to make next.
fn next_call(line: &str) -> Option<Value> {
    let call = line.split_once("codemode(")?.1.strip_suffix(')')?;
    Some(serde_json::from_str(call).unwrap())
}

/// Follows a first reply's size line to the end of the text.
fn read_rest(rig: &Rig, context: &Context, first: &str) -> String {
    let mut next = next_call(first.lines().nth(1).unwrap());
    let mut rest = String::new();
    while let Some(arguments) = next {
        let reply = request(rig, context, arguments).unwrap();
        let (line, piece) = text(&reply).split_once('\n').unwrap();
        rest.push_str(piece);
        next = next_call(line);
        assert!(next.is_some() || line.ends_with(" (end)"), "{line}");
    }
    rest
}

fn agent(id: &str) -> Context {
    let mut context = context();
    context.scope.as_mut().unwrap().attributes.agent_id = Some(id.into());
    context
}

#[test]
fn large_results_complete_and_can_be_read_to_their_end() {
    let rig = rig("large-results", false);
    for (key, code, whole) in [
        (
            "string",
            "return 'abcd'.repeat(15000);",
            "abcd".repeat(15_000),
        ),
        (
            "array",
            "return Array.from({length: 9000}, (_, n) => 'item ' + n);",
            json!((0..9_000).map(|n| format!("item {n}")).collect::<Vec<_>>()).to_string(),
        ),
        (
            "lines",
            "return 'line\\n'.repeat(5000);",
            "line\n".repeat(5_000),
        ),
        (
            "multibyte",
            "console.log('→ printed'); return 'a' + '😀'.repeat(30000);",
            format!("a{}\n\nOutput:\n→ printed\n", "😀".repeat(30_000)),
        ),
    ] {
        let reply = call(&rig, key, code, WAIT);
        let first = text(&reply);
        assert_eq!(reply["structuredContent"]["status"], "completed", "{key}");
        assert!(reply.get("isError").is_none());
        // The program's own value is complete whatever the text shows.
        let value = &reply["structuredContent"]["value"];
        let value = value
            .as_str()
            .map_or_else(|| value.to_string(), str::to_owned);
        assert!(whole.starts_with(&value));
        let line = first.lines().nth(1).unwrap();
        assert!(line.starts_with("Large result: "), "{line}");
        let shown = next_call(line).unwrap()["offset"].as_u64().unwrap() as usize;
        assert!(first.contains(&format!("\nReturn value, cut:\n{}", &whole[..shown])));
        assert_eq!(read_rest(&rig, &context(), first), whole[shown..], "{key}");
    }
}

#[test]
fn a_result_of_40_kb_still_fits_in_one_reply() {
    let rig = rig("large-fits", false);
    let reply = call(&rig, "fits", "return 'x'.repeat(40000);", WAIT);
    let (_, rest) = text(&reply).split_once('\n').unwrap();
    assert_eq!(rest, format!("\nReturn value:\n{}\n", "x".repeat(40_000)));
}

#[test]
fn only_the_caller_that_ran_a_program_can_read_its_result() {
    let rig = rig("large-owner", false);
    let run = |context: &Context, key: &str| {
        let reply = rig
            .fixture
            .module
            .handle_tool(
                context,
                ToolCallRequest::new("codemode", json!({"code":"return 'x'.repeat(60000);"}))
                    .with_call_key(key),
                WAIT,
            )
            .unwrap();
        reply["structuredContent"]["run_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let read = |context: &Context, id: &str| request(&rig, context, json!({"run_id":id}));
    let own = run(&context(), "own");
    let worker = run(&worker_context("task-1"), "worker");
    let answer = read(&context(), &own).unwrap();
    assert!(text(&answer).starts_with("Bytes 0 to "));
    assert!(text(&read(&worker_context("task-1"), &worker).unwrap()).starts_with("Bytes 0 to "));

    let missing = read(&context(), &"0".repeat(64)).unwrap_err();
    assert_eq!(missing.code, "run_not_found");
    assert_eq!(
        missing.message,
        "No such result. Results can be read for 24 hours."
    );
    for (reader, id) in [
        (agent("other"), &own),
        // Workers of one agent, and that agent itself, are different callers.
        (worker_context("task-2"), &worker),
        (context(), &worker),
        (worker_context("task-1"), &own),
        // Neither a scope ref nor an empty agent id reaches a worker's run.
        (agent("task-1"), &worker),
    ] {
        assert_eq!(read(&reader, id).unwrap_err(), missing);
    }

    rig.fixture.clock.advance(24 * 60 * 60 * 1000);
    assert_eq!(read(&context(), &own).unwrap(), answer);
    // Past its time, but not yet swept.
    rig.fixture.clock.advance(1);
    assert_eq!(read(&context(), &own).unwrap_err(), missing);
    let store = rig.fixture.module.rt.store();
    let pruned = basal_core::codemode::retention::sweep(store, rig.fixture.clock.now_ms()).unwrap();
    assert!(pruned.contains(&own));
    assert_eq!(read(&context(), &own).unwrap_err(), missing);
}

#[test]
fn reading_needs_no_slot_and_opens_no_scope_while_two_programs_run() {
    let rig = rig("large-slots", false);
    let done = call(&rig, "done", "return 'x'.repeat(60000);", WAIT);
    let mut unfinished = Value::Null;
    for key in ["first", "second"] {
        let reply = call(&rig, key, "return await tools.echo({n:1});", Duration::ZERO);
        assert_eq!(reply["structuredContent"]["status"], "running");
        unfinished = reply["structuredContent"]["run_id"].clone();
    }
    rig.core.wait_sent(2);
    let store = rig.fixture.module.rt.store();
    let opens = rig.core.opens.lock().unwrap().len();
    let workers = rig.fixture.module.codemode_pool.handouts().len();
    let reply = request(
        &rig,
        &context(),
        json!({"run_id":done["structuredContent"]["run_id"],"offset":59_990}),
    )
    .unwrap();
    assert_eq!(
        text(&reply),
        "Bytes 59,990 to 60,000 of 60,000 (end)\nxxxxxxxxxx"
    );
    let error = request(&rig, &context(), json!({"run_id":unfinished})).unwrap_err();
    assert_eq!(error.code, "run_not_finished");
    // Another caller doesn't learn that the program is running.
    let error = request(&rig, &agent("other"), json!({"run_id":unfinished})).unwrap_err();
    assert_eq!(error.code, "run_not_found");
    assert_eq!(rig.core.opens.lock().unwrap().len(), opens);
    assert_eq!(rig.fixture.module.codemode_pool.handouts().len(), workers);
    let runs: i64 = store
        .read(|conn| Ok(conn.query_row("SELECT COUNT(*) FROM codemode_runs", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(runs, 3);
    rig.core.release();
}

#[test]
fn mixed_or_missing_arguments_are_refused_in_plain_sentences() {
    let rig = rig("large-arguments", false);
    for (arguments, field, message) in [
        (
            json!({"code":"return 1;","run_id":"r"}),
            "run_id",
            "Give either code or run_id, not both: code runs a program, run_id reads on in an earlier result.",
        ),
        (
            json!({}),
            "code",
            "Give code to run a program, or run_id to read on in an earlier result.",
        ),
        (
            json!({"offset":5}),
            "run_id",
            "Give code to run a program, or run_id to read on in an earlier result.",
        ),
        (
            json!({"code":"return 1;","offset":5}),
            "offset",
            "offset goes only with run_id, to read on in an earlier result.",
        ),
        (
            json!({"run_id":"r","limits":{"tool_calls":1}}),
            "limits",
            "limits goes only with code. Reading on takes run_id and offset.",
        ),
        (
            json!({"run_id":"r","description":"d"}),
            "description",
            "description goes only with code. Reading on takes run_id and offset.",
        ),
        (
            json!({"run_id":7}),
            "run_id",
            "run_id must be text, as an earlier reply gave it.",
        ),
        (
            json!({"run_id":"r","offset":-1}),
            "offset",
            "offset must be a whole number of bytes, 0 or more.",
        ),
    ] {
        let error = request(&rig, &context(), arguments.clone()).unwrap_err();
        assert_eq!(error.code, "invalid_request", "{arguments}");
        assert_eq!(error.message, message, "{arguments}");
        assert_eq!(error.detail, Some(json!({"field":field})), "{arguments}");
    }
    assert!(rig.core.opens.lock().unwrap().is_empty());
}

#[test]
fn a_call_pinned_to_the_previous_definition_runs_and_is_not_offered_reading_on() {
    let schema = serde_json::from_str(include_str!(
        "../../src/schema_history/codemode-30a862f9.json"
    ))
    .unwrap();
    let previous = cortexkit_role_tool_provider::catalog::schema_digest(&schema).unwrap();
    // The pin the recorded chat views carry for that definition.
    assert_eq!(
        previous,
        "30a862f90a3a50d71e4d33f7c96a5b171bce128bc6a864f0ca68b117e220119e"
    );
    let current = basal_module::tool::catalog_tool().schema_digest;
    let rig = rig("large-previous-pin", false);
    for (digest, offered) in [(previous, false), (current, true)] {
        let reply = rig
            .fixture
            .module
            .handle_tool(
                &context(),
                ToolCallRequest::new("codemode", json!({"code":"return 'x'.repeat(93411);"}))
                    .with_schema_pin(&SchemaPin::new("codemode", &digest, 1))
                    .with_call_key(&digest),
                WAIT,
            )
            .unwrap();
        assert_eq!(reply["structuredContent"]["status"], "completed");
        let line = text(&reply).lines().nth(1).unwrap();
        assert!(
            line.starts_with("Large result: 93,411 bytes, the first "),
            "{line}"
        );
        assert_eq!(line.contains("run_id"), offered, "{line}");
        assert_eq!(
            line.ends_with("Return less to see it whole."),
            !offered,
            "{line}"
        );
        assert!(reply["structuredContent"].get("read_on").is_none());
    }
}

#[test]
fn a_value_over_one_mib_completes_and_both_replies_say_it_was_not_kept() {
    const SENTENCE: &str = "The program finished and its tool calls ran. Its result has 3,200,002 bytes; results over 1 MiB are not kept, so return less to see it.";
    let rig = rig("large-not-kept", false);
    let reply = call(
        &rig,
        "huge",
        "console.log('kept'); return 'x'.repeat(3200000);",
        WAIT,
    );
    let fields = &reply["structuredContent"];
    assert_eq!(fields["status"], "completed");
    assert_eq!(fields["partial"], true);
    assert_eq!(
        fields["value"],
        json!({"omitted":true,"original_bytes":3_200_002})
    );
    assert!(reply.get("isError").is_none());
    assert_eq!(text(&reply).lines().nth(1), Some(SENTENCE));
    assert!(text(&reply).contains("\nOutput:\nkept\n"));
    let read = request(&rig, &context(), json!({"run_id":fields["run_id"]})).unwrap();
    assert_eq!(
        text(&read),
        format!("{SENTENCE}\nBytes 0 to 13 of 13 (end)\nOutput:\nkept\n")
    );
}

#[test]
fn a_held_program_delivers_its_large_result_late_and_it_can_be_read_on() {
    let rig = rig("large-late", false);
    let reply = call(
        &rig,
        "late",
        "await tools.echo({n:1}); return 'late '.repeat(20000);",
        Duration::ZERO,
    );
    assert_eq!(reply["structuredContent"]["status"], "running");
    rig.core.wait_sent(1);
    rig.core.release();
    let give_up = std::time::Instant::now() + WAIT;
    let entry = loop {
        let page = rig
            .fixture
            .module
            .handle_tool(
                &context(),
                ToolCallRequest::new("late_results", json!({"since":null})),
                Duration::ZERO,
            )
            .unwrap();
        if let Some(entry) = page["entries"].get(0) {
            break entry.clone();
        }
        assert!(std::time::Instant::now() < give_up, "no late result");
        std::thread::sleep(Duration::from_millis(20));
    };
    let whole = "late ".repeat(20_000);
    assert_eq!(entry["result"]["structuredContent"]["value"], whole);
    let first = text(&entry["result"]);
    let line = first.lines().nth(1).unwrap();
    assert!(
        line.starts_with("Large result: 100,000 bytes, the first "),
        "{line}"
    );
    let shown = next_call(line).unwrap()["offset"].as_u64().unwrap() as usize;
    assert_eq!(read_rest(&rig, &context(), first), whole[shown..]);
}
