//! Codemode's confined wire contract, without the flow parent's journal or hosts.

mod common;

use std::time::Duration;

use basal_proto::{
    ActivationRequest, ActivationResult, BudgetKind, Budgets, CallKind, Failure, HostCall,
    JsonText, MAX_VALUE_BYTES, Outcome, ParentMessage, PreludeHash, Primitive, Profile, Settlement,
    WorkerMessage,
};
use basal_testkit::WorkerProcess;
use serde_json::{Value, json};

const WAIT: Duration = Duration::from_secs(15);

fn request(script: &str) -> ActivationRequest {
    ActivationRequest {
        activation_id: 1,
        profile: Profile::Codemode,
        tools: vec!["echo".into()],
        prelude_hash: basal_worker::engine::codemode_prelude_hash(),
        script: script.into(),
        trigger: JsonText::null(),
        self_input: JsonText::null(),
        params_input: JsonText::null(),
        budgets: Budgets {
            js_time_micros: 10_000_000,
            memory_bytes: 64 * 1024 * 1024,
            stack_bytes: 1024 * 1024,
            max_value_bytes: MAX_VALUE_BYTES as u32,
        },
        prefix: vec![],
    }
}

#[derive(Debug)]
struct Report {
    result: ActivationResult,
    calls: Vec<HostCall>,
    lines: Vec<String>,
}

fn run(req: ActivationRequest) -> Report {
    let mut worker = WorkerProcess::spawn(&common::worker_binary()).expect("spawn");
    let welcome = worker.handshake(WAIT).expect("handshake");
    assert_eq!(welcome.prelude_hash, basal_worker::engine::prelude_hash());
    assert_eq!(
        welcome.codemode_prelude_hash,
        basal_worker::engine::codemode_prelude_hash()
    );
    worker
        .send(&ParentMessage::Activate(Box::new(req)))
        .expect("activate");
    let mut calls = Vec::new();
    let mut lines = Vec::new();
    loop {
        match worker.recv(WAIT).expect("worker message") {
            WorkerMessage::Console { line } => lines.push(line),
            WorkerMessage::HostCall(call) => calls.push(call),
            WorkerMessage::Blocked { awaiting } => {
                let position = awaiting[0];
                let call = calls
                    .iter()
                    .find(|c| c.position == position)
                    .expect("pending call");
                let (settlement, value) =
                    match &call.kind {
                        CallKind::Tool { name } if name == "calendar.events_list" => {
                            let input: Value = serde_json::from_str(call.args.as_str()).unwrap();
                            if input["refuse"] == true {
                                (Settlement::Rejected, JsonText::new(json!({
                                "code": "not_started", "detail": {"consent": "approved"},
                            }).to_string()).unwrap())
                            } else {
                                (Settlement::Fulfilled, JsonText::new(json!({
                                "ability": "@cortexkit/ability-calendar", "result": input,
                            }).to_string()).unwrap())
                            }
                        }
                        CallKind::Tool { name } if name == "reject" => {
                            (Settlement::Rejected, call.args.clone())
                        }
                        _ => (Settlement::Fulfilled, call.args.clone()),
                    };
                worker
                    .send(&ParentMessage::Deliver(Outcome {
                        position,
                        settlement,
                        value,
                        delivery_order: position + 1,
                    }))
                    .expect("deliver");
            }
            WorkerMessage::Finished {
                activation_id,
                result,
            } => {
                assert_eq!(activation_id, 1);
                return Report {
                    result,
                    calls,
                    lines,
                };
            }
            other => panic!("unexpected worker message: {other:?}"),
        }
    }
}

fn value(report: &Report) -> Value {
    match &report.result {
        ActivationResult::Completed { value } => serde_json::from_str(value.as_str()).unwrap(),
        other => panic!("expected completion: {other:?}"),
    }
}

#[test]
fn script_refusal_hides_translation_causes() {
    let mut req = request(
        r#"
        const failures = [
            { detail: { consent: 'approved', causes: ['translation note'], nested: { causes: [1] } },
              causes: 'top-level data' },
            { detail: { causes: null } },
            { detail: {} },
            { detail: 'keep me' },
            { detail: null },
            { detail: [] },
            {},
        ];
        const observed = [];
        for (const data of failures) {
            try {
                await tools.reject(data);
                observed.push('fulfilled');
            } catch (e) {
                observed.push([e.detail, e.data, Object.hasOwn(e.data, 'detail'),
                    e.detail === e.data.detail]);
            }
        }
        return { observed, success: await tools.echo({ detail: { causes: ['ordinary value'] } }) };
        "#,
    );
    req.tools.push("reject".into());
    let result = value(&run(req));
    let mixed = json!({"consent": "approved", "nested": {"causes": [1]}});
    assert_eq!(
        result["observed"],
        json!([
            [mixed, {"detail": mixed, "causes": "top-level data"}, true, true],
            [null, {}, false, true],
            [{}, {"detail": {}}, true, true],
            ["keep me", {"detail": "keep me"}, true, true],
            [null, {"detail": null}, true, true],
            [[], {"detail": []}, true, true],
            [null, {}, false, true],
        ])
    );
    assert_eq!(
        result["success"],
        json!({"detail": {"causes": ["ordinary value"]}})
    );
}

#[test]
fn codemode_exposes_only_tools_console_and_frozen_intrinsics() {
    let report = run(request(
        r#"
        const forbidden = ['ops','sh','sink','kv','facts','llm','classify','fs','git','net','step',
            'self','trigger','now','random','eval','Function','Atomics','SharedArrayBuffer','Intl',
            'setTimeout','queueMicrotask','print','os','std'];
        const roots = [globalThis, tools, tools.echo, console, console.log, Object, Object.prototype,
            Date, Date.prototype, Math, Promise, Promise.prototype,
            Object.getPrototypeOf(async function() {}), Object.getPrototypeOf(function*() {})];
        return [Object.getPrototypeOf(tools) === null, Object.keys(tools), Object.keys(console),
            roots.every(Object.isFrozen), forbidden.every(k => typeof globalThis[k] === 'undefined'),
            (function() {}).constructor === undefined, Error.prepareStackTrace === undefined,
            Error.stackTraceLimit === undefined];
    "#,
    ));
    assert_eq!(
        value(&report),
        json!([true, ["echo"], ["log"], true, true, true, true, true])
    );
    assert!(report.calls.is_empty());
}

#[test]
fn codemode_unknown_tool_access_names_the_tool_and_lists_the_catalog() {
    let mut req = request(
        r#"
        try { await tools.work({}); return 'reached'; }
        catch (e) { return [e instanceof TypeError, e.message]; }
    "#,
    );
    req.tools = vec!["echo".into(), "bash".into()];
    let report = run(req);
    assert_eq!(
        value(&report),
        json!([
            true,
            "tools.work is not available in this codemode run. Available tools: bash, echo (2). Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep."
        ])
    );
    assert!(report.calls.is_empty());
}

#[test]
fn codemode_missing_tool_suggests_catalog_name_for_host_prefix() {
    let mut req = request(
        r#"
        try { await tools.aft_inspect({}); return 'reached'; }
        catch (e) { return [e instanceof TypeError, e.message]; }
    "#,
    );
    req.tools = vec!["inspect".into(), "echo".into()];
    let report = run(req);
    assert_eq!(
        value(&report),
        json!([
            true,
            "tools.aft_inspect is not available in this codemode run. Did you mean tools.inspect? In programs a tool is called by its catalog name, not the name your host shows. Available tools: echo, inspect (2). Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep."
        ])
    );
    assert!(report.calls.is_empty());
}

#[test]
fn codemode_missing_tool_suggestion_matches_case_insensitively() {
    let mut req = request(
        r#"
        try { await tools.mcp_Flow({}); return 'reached'; }
        catch (e) { return [e instanceof TypeError, e.message]; }
    "#,
    );
    req.tools = vec!["flow".into(), "echo".into()];
    let report = run(req);
    assert_eq!(
        value(&report),
        json!([
            true,
            "tools.mcp_Flow is not available in this codemode run. Did you mean tools.flow? In programs a tool is called by its catalog name, not the name your host shows. Available tools: echo, flow (2). Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep."
        ])
    );
    assert!(report.calls.is_empty());
}

#[test]
fn codemode_missing_tool_does_not_suggest_a_shared_suffix() {
    let program = r#"
        return ['web_search', 'mcp_Search'].map(name => {
            try { return tools[name]; } catch (e) { return e.message; }
        });
    "#;
    for large in [false, true] {
        let mut req = request(program);
        req.tools.push("search".into());
        if large {
            req.tools.extend((0..20).map(|i| format!("tool_{i}")));
        }
        let report = run(req);
        let result = value(&report);
        let web = result[0].as_str().unwrap();
        assert!(
            !web.contains("Did you mean") && !web.contains(" Similar:"),
            "{web}"
        );
        let host = result[1].as_str().unwrap();
        let hint = if large {
            "Similar: search."
        } else {
            "Did you mean tools.search?"
        };
        assert!(host.contains(hint), "{host}");
    }
}

#[test]
fn codemode_stack_observer_keeps_private_frames_out_of_programs() {
    let report = run(request(
        r#"
        let called = 0;
        const probe = () => { called++; return 'unexpected'; };
        try { WeakMap.prototype.set = probe; } catch (_) {}
        try { Error.prepareStackTrace = probe; } catch (_) {}
        try { Error.stackTraceLimit = 64; } catch (_) {}
        const error = new Error('test');
        Object.defineProperty(error, 'message', { get: probe });
        Object.defineProperty(error, 'name', { get: probe });
        const target = {};
        try { Error.captureStackTrace(target); } catch (_) {}
        try { Error.captureStackTrace(error); } catch (_) {}
        try { await tools.missing({}); } catch (e) {
            return [called, Error.prepareStackTrace, Error.stackTraceLimit,
                target.stack ?? '', e.stack ?? ''];
        }
    "#,
    ));
    assert_eq!(value(&report), json!([0, null, null, "", ""]));
}

#[test]
fn codemode_stack_observer_bounds_source_and_leaves_flows_unchanged() {
    let prefix = "throw new Error('x'); // ";
    let source = format!("{prefix}{}", "é".repeat(400));
    let report = run(request(&source));
    assert_eq!(
        report.result,
        ActivationResult::Failed(Failure::Script {
            message: format!(
                "Error: x\nat line 1: {prefix}{}",
                "é".repeat(160 - prefix.len())
            ),
        })
    );

    let report = common::parent().run("flow-error", &source);
    assert_eq!(
        *common::finished(&report),
        ActivationResult::Failed(Failure::Script {
            message: "Error: x".into()
        })
    );
}

#[test]
fn codemode_stack_observer_many_errors_stay_within_budget() {
    let started = std::time::Instant::now();
    let mut req = request(
        "for (let i = 0; i < 100000; i++) { try { throw new Error('caught'); } catch (_) {} } return true;",
    );
    req.budgets.memory_bytes = 2 * 1024 * 1024;
    let report = run(req);
    assert_eq!(value(&report), json!(true));
    eprintln!("100,000 caught errors: {:?}", started.elapsed());
}

#[test]
fn codemode_missing_tool_without_match_has_no_suggestion() {
    let mut req = request(
        r#"
        try { await tools.zzz_nope({}); return 'reached'; }
        catch (e) { return [e instanceof TypeError, e.message]; }
    "#,
    );
    req.tools = vec!["echo".into(), "bash".into()];
    let report = run(req);
    assert_eq!(
        value(&report),
        json!([
            true,
            "tools.zzz_nope is not available in this codemode run. Available tools: bash, echo (2). Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep."
        ])
    );
    assert!(report.calls.is_empty());
}

/// A worker session calls no tool outside its programs, so the error doesn't
/// send it there. Similar names from its own list still come first.
#[test]
fn codemode_missing_tool_tells_a_worker_to_ask_its_fonso() {
    let program = "try { tools.linear_save; } catch (e) { return e.message; }";
    let closing = "To wait inside a program, use waitFor or sleep. Workers have no tools from plugins. If you need one, tell your Fonso what you need.";
    let mut req = request(program);
    req.self_input = JsonText::new(r#"{"worker":true}"#).unwrap();
    assert_eq!(
        value(&run(req.clone())),
        format!(
            "tools.linear_save is not available in this codemode run. Available tools: echo (1). {closing}"
        )
    );
    req.tools = (0..20).map(|i| format!("tool_{i:02}")).collect();
    req.tools.push("save_draft".into());
    assert_eq!(
        value(&run(req)),
        format!(
            "tools.linear_save is not available in this codemode run. Similar: save_draft. Object.keys(tools) lists all 21. {closing}"
        )
    );
}

#[test]
fn codemode_missing_tool_with_two_matches_has_no_suggestion() {
    let mut req = request(
        r#"
        try { await tools.x_foo_bar({}); return 'reached'; }
        catch (e) { return [e instanceof TypeError, e.message]; }
    "#,
    );
    req.tools = vec!["bar".into(), "foo_bar".into()];
    let report = run(req);
    assert_eq!(
        value(&report),
        json!([
            true,
            "tools.x_foo_bar is not available in this codemode run. Available tools: bar, foo_bar (2). Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep."
        ])
    );
    assert!(report.calls.is_empty());
}

#[test]
fn codemode_missing_tool_compacts_351_names() {
    let mut req = request(
        r#"
        const miss = (key) => {
            try { return tools[key]; }
            catch (e) { return [e instanceof TypeError, Object.keys(e), e.message]; }
        };
        return [Object.keys(tools).length, miss('linear_save_issue'), miss('linear_save'),
            miss('linear_publish'), miss('aft_inspect'), miss('serach'), miss('events-get')];
        "#,
    );
    req.tools = (0..340).map(|i| format!("linear_list_{i}")).collect();
    req.tools.extend(
        [
            "linear_UpdateIssue",
            "linear_CreateIssue",
            "linear_IssueSearch",
            "linear_save_IssueDraft",
            "other_UpdateIssue",
            "z_IssueHistory",
            "inspect",
            "search",
            "calendar.events_get",
            "calendar.events_list",
            "echo",
            "bash",
        ]
        .map(str::to_owned),
    );
    let report = run(req);
    let expected = |key, similar| {
        json!([
            true,
            [],
            format!(
                "tools.{key} is not available in this codemode run.{similar} Object.keys(tools) lists all 351. Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep."
            )
        ])
    };
    assert_eq!(
        value(&report),
        json!([
            351,
            expected(
                "linear_save_issue",
                " Similar: linear_save_IssueDraft, linear_CreateIssue, linear_IssueSearch, linear_UpdateIssue, other_UpdateIssue."
            ),
            expected("linear_save", " Similar: linear_save_IssueDraft."),
            expected("linear_publish", ""),
            expected("aft_inspect", " Similar: inspect."),
            expected("serach", " Similar: search."),
            expected(
                "events-get",
                " Similar: calendar.events_get, calendar.events_list."
            )
        ])
    );
    assert!(report.calls.is_empty());
}

#[test]
fn codemode_missing_tool_list_is_bounded_even_with_only_twenty_tools() {
    let mut req = request("try { tools.issue_save; } catch (e) { return e.message; }");
    let short: Vec<_> = (0..20).map(|i| format!("tool_{i:02}")).collect();
    req.tools = short.clone();
    let closing = "Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep.";
    assert_eq!(
        value(&run(req.clone())),
        format!(
            "tools.issue_save is not available in this codemode run. Available tools: {} (20). {closing}",
            short.join(", ")
        )
    );

    let long: Vec<_> = (0..8)
        .map(|i| format!("issue_{i}_{}", "x".repeat(120)))
        .collect();
    req.tools[..long.len()].clone_from_slice(&long);
    let result = value(&run(req));
    assert_eq!(
        result,
        format!(
            "tools.issue_save is not available in this codemode run. Similar: {}. Object.keys(tools) lists all 20. {closing}",
            long[..5].join(", ")
        )
    );
    assert!(result.as_str().unwrap().len() < 1000);
}

#[test]
fn codemode_missing_tool_abbreviates_a_computed_key_without_splitting_a_character() {
    let mut req = request(
        "try { tools['inspect_' + 'x'.repeat(119) + '🐈…']; } catch (e) { return e.message; }",
    );
    req.tools = (0..20).map(|i| format!("tool_{i:02}")).collect();
    req.tools.push("inspect".into());
    assert_eq!(
        value(&run(req)),
        format!(
            "tools.inspect_{}🐈… is not available in this codemode run. Object.keys(tools) lists all 21. Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep.",
            "x".repeat(119)
        )
    );
}

#[test]
fn codemode_missing_tool_suggestions_leave_cpu_budget_with_a_thousand_names() {
    let mut req = request(
        r#"
        let matches = 0;
        for (let i = 0; i < 8; i++) {
            try { tools['events_missing_' + i]; }
            catch (e) {
                if (e.message.includes(' Similar: events_') &&
                    e.message.endsWith('To wait inside a program, use waitFor or sleep.')) matches++;
            }
        }
        return matches;
        "#,
    );
    req.tools = (0..500)
        .flat_map(|i| {
            ["events", "calendars"].map(|kind| format!("{kind}_{i:03}_{}", "x".repeat(114)))
        })
        .collect();
    // Completion proves indexing and eight ranked misses fit in a twentieth of
    // the usual CPU budget, regardless of time spent descheduled.
    req.budgets.js_time_micros = 500_000;
    assert_eq!(value(&run(req)), 8);
}

#[test]
fn codemode_missing_tool_in_large_group_points_to_its_actions() {
    let mut req = request(
        r#"
        const miss = (action) => {
            try { return tools.calendar[action]; }
            catch (e) { return [e instanceof TypeError, Object.keys(e), e.message]; }
        };
        return [miss('events_save'), miss('nope')];
        "#,
    );
    req.tools
        .extend((0..19).map(|i| format!("calendar.calendars_{i:02}")));
    req.tools
        .extend(["calendar.events_list".into(), "calendar.events_get".into()]);
    assert_eq!(
        value(&run(req)),
        json!([
            [
                true,
                [],
                "tools.calendar.events_save is not available in this codemode run. Similar: calendar.events_get, calendar.events_list. Object.keys(tools.calendar) lists all 21."
            ],
            [
                true,
                [],
                "tools.calendar.nope is not available in this codemode run. Object.keys(tools.calendar) lists all 21."
            ]
        ])
    );
}

#[test]
fn codemode_ability_namespaces_are_frozen_and_list_their_actions() {
    let mut req = request(
        r#"
        const calendar = tools.calendar;
        const attempt = f => { try { f(); return ''; } catch (e) { return e.message; } };
        let refusal;
        try { await calendar.events_list({refuse: true}); }
        catch (e) { refusal = [e.code, e.detail]; }
        return {
            tools: Object.keys(tools), actions: Object.keys(calendar),
            frozen: Object.isFrozen(calendar) && Object.isFrozen(calendar.events_list),
            noPrototype: Object.getPrototypeOf(calendar) === null,
            noDottedKey: !Object.hasOwn(tools, 'calendar.events_list'),
            writeRefused: !!attempt(() => { calendar.events_list = 1; }),
            awaitable: (await calendar) === calendar,
            json: JSON.stringify(calendar),
            missingTool: attempt(() => tools.missing),
            missingAction: attempt(() => calendar.missing),
            output: await calendar.events_list({from_ms: 10}),
            refusal,
        };
    "#,
    );
    req.tools
        .extend(["calendar.events_list".into(), "calendar.events_get".into()]);
    let report = run(req);
    let result = value(&report);
    assert_eq!(result["tools"], json!(["echo", "calendar"]));
    assert_eq!(result["actions"], json!(["events_list", "events_get"]));
    for key in [
        "frozen",
        "noPrototype",
        "noDottedKey",
        "writeRefused",
        "awaitable",
    ] {
        assert_eq!(result[key], true, "{key}");
    }
    assert_eq!(result["json"], "{}");
    assert_eq!(
        result["missingTool"],
        "tools.missing is not available in this codemode run. Available tools: calendar (events_get, events_list), echo (2). Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep."
    );
    assert_eq!(
        result["missingAction"],
        "tools.calendar.missing is not available in this codemode run. Available tools: calendar (events_get, events_list), echo (2)."
    );
    assert_eq!(result["output"], json!({"from_ms":10}));
    assert_eq!(
        result["refusal"],
        json!(["not_started", {"consent":"approved"}])
    );
    assert_eq!(report.calls.len(), 2);
    assert!(report.calls.iter().all(|call| call.kind
        == CallKind::Tool {
            name: "calendar.events_list".into()
        }));
}

#[test]
fn codemode_uncaught_unknown_tool_is_a_script_error_naming_it() {
    let report = run(request("return await tools.ctx_expand({});"));
    match &report.result {
        ActivationResult::Failed(Failure::Script { message }) => {
            // Codemode hides stack traces: the message and the program's own line
            // are the whole text.
            assert_eq!(
                message,
                "TypeError: tools.ctx_expand is not available in this codemode run. Available tools: echo (1). Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep.\nat line 1: return await tools.ctx_expand({});"
            );
        }
        other => panic!("expected a script failure: {other:?}"),
    }
    assert!(report.calls.is_empty());
}

#[test]
fn codemode_tools_keeps_keys_in_typeof_await_and_json_working() {
    let report = run(request(
        r#"
        const awaited = await tools;
        return [Object.keys(tools), 'echo' in tools, 'work' in tools, typeof tools.echo,
            awaited === tools, JSON.stringify(tools), JSON.stringify({tools}), tools.then, tools.toJSON,
            tools[Symbol.iterator], tools[Symbol.toPrimitive], tools[Symbol.toStringTag],
            Object.prototype.toString.call(tools), Object.getOwnPropertyNames(tools),
            Object.getOwnPropertySymbols(tools).length, (await tools.echo(3))];
    "#,
    ));
    assert_eq!(
        value(&report),
        json!([
            ["echo"],
            true,
            false,
            "function",
            true,
            "{}",
            "{\"tools\":{}}",
            null,
            null,
            null,
            null,
            null,
            "[object Object]",
            ["echo"],
            0,
            3
        ])
    );
    assert_eq!(report.calls.len(), 1);
}

#[test]
fn codemode_tools_entries_cannot_be_replaced_or_added() {
    let report = run(request(
        r#"
        const echo = tools.echo;
        const refused = [
            () => { tools.echo = 1; },
            () => { tools.work = 1; },
            () => { delete tools.echo; },
            () => Object.defineProperty(tools, 'echo', { value: 1 }),
            () => Object.defineProperty(tools, 'work', { value: 1 }),
            () => Object.setPrototypeOf(tools, {}),
        ].map(f => { try { f(); return false; } catch (e) { return e instanceof TypeError; } });
        return [refused, tools.echo === echo, Object.isFrozen(tools),
            Object.getPrototypeOf(tools) === null, Object.keys(tools)];
    "#,
    ));
    assert_eq!(
        value(&report),
        json!([
            [true, true, true, true, true, true],
            true,
            true,
            true,
            ["echo"]
        ])
    );
    assert!(report.calls.is_empty());
}

#[test]
fn codemode_clock_and_random_are_worker_native() {
    let report = run(request(
        r#"
        const before = Date.now();
        const instance = new Date();
        const text = Date();
        const randoms = Array.from({length: 8}, () => Math.random());
        return [before > 1_600_000_000_000, instance.getTime() >= before,
            Date.parse(text) >= before, Date.now() >= instance.getTime(),
            randoms.every(x => x >= 0 && x < 1), new Set(randoms).size > 1];
    "#,
    ));
    assert_eq!(value(&report), json!([true, true, true, true, true, true]));
    assert!(
        report.calls.is_empty(),
        "native clock/random reached the parent: {:?}",
        report.calls
    );
}

#[test]
fn codemode_dates_are_utc_only() {
    let report = run(request(
        r#"
        let refused = 0;
        for (const text of ['2026-01-02T12:00:00', 'January 2, 2026', '2026/01/02']) {
            try { new Date(text); } catch (e) { if (e instanceof RangeError) refused++; }
        }
        return [refused, Number.isNaN(Date.parse('2026-01-02T12:00:00')),
            new Date(2026, 0, 2, 12).toISOString(), new Date('2026-01-02').toISOString(),
            new Date('2026-01-02T12:00:00+02:00').toISOString(),
            typeof new Date().getHours, Date.prototype.constructor === Date];
    "#,
    ));
    assert_eq!(
        value(&report),
        json!([
            3,
            true,
            "2026-01-02T12:00:00.000Z",
            "2026-01-02T00:00:00.000Z",
            "2026-01-02T10:00:00.000Z",
            "undefined",
            true
        ])
    );
    assert!(report.calls.is_empty());
}

#[test]
fn codemode_console_formats_and_sends_lines_without_host_calls() {
    let report = run(request(
        r#"
        console.log('a', 1);
        const circular = {}; circular.self = circular;
        console.log({x:1}, undefined, 1n, circular);
        console.log();
        return 4;
    "#,
    ));
    assert_eq!(value(&report), json!(4));
    assert_eq!(
        report.lines,
        ["a 1\n", "{\"x\":1} undefined 1 [object Object]\n", "\n"]
    );
    assert!(report.calls.is_empty());
}

#[test]
fn codemode_half_an_emoji_becomes_a_replacement_character() {
    let report = run(request(
        r#"
        const half = 'ab😀'.slice(0, 3);
        console.log(half, '😀');
        const input = {text: half, [half]: '\\ud83d', whole: '😀', low: '😀'.slice(1), end: half + '\\'};
        const echoed = await tools.echo(input);
        return {echoed, half};
    "#,
    ));
    let input = json!({
        "text":"ab\u{FFFD}", "ab\u{FFFD}":"\\ud83d", "whole":"😀", "low":"\u{FFFD}", "end":"ab\u{FFFD}\\",
    });
    assert_eq!(
        serde_json::from_str::<Value>(report.calls[0].args.as_str()).unwrap(),
        input
    );
    assert_eq!(report.lines, ["ab\u{FFFD} 😀\n"]);
    assert_eq!(value(&report), json!({"echoed":input, "half":"ab\u{FFFD}"}));

    for (script, message) in [
        ("throw new Error('ab😀'.slice(0, 3));", "Error: ab\u{FFFD}"),
        ("throw 'ab😀'.slice(0, 3);", "uncaught ab\u{FFFD}"),
    ] {
        let report = run(request(script));
        let ActivationResult::Failed(Failure::Script { message: failure }) = &report.result else {
            panic!("expected a script failure: {:?}", report.result);
        };
        assert!(failure.starts_with(message), "{failure}");
    }
}

#[test]
fn codemode_tool_input_crosses_as_json_and_unawaited_calls_drain() {
    let report = run(request("tools.echo({a:1}); tools.echo({b:2}); return 4;"));
    assert_eq!(value(&report), json!(4));
    assert_eq!(report.calls.len(), 2);
    for call in &report.calls {
        assert_eq!(
            call.kind,
            CallKind::Tool {
                name: "echo".into()
            }
        );
    }
    assert_eq!(report.calls[0].args.as_str(), "{\"a\":1}");
    assert_eq!(report.calls[1].args.as_str(), "{\"b\":2}");
}

#[test]
fn codemode_rejects_the_wrong_profile_prelude_hash() {
    let mut req = request("return 4");
    let actual = req.prelude_hash;
    req.prelude_hash = basal_worker::engine::prelude_hash();
    let expected = req.prelude_hash;
    assert_ne!(actual, expected);
    let report = run(req);
    assert_eq!(
        report.result,
        ActivationResult::Failed(Failure::EngineMismatch { actual, expected })
    );
    assert!(report.calls.is_empty());
}

#[test]
fn prelude_hashes_are_hashes_of_the_embedded_sources() {
    let flow = PreludeHash::of(include_str!("../src/prelude.js"));
    let codemode = include_str!("../src/codemode_prelude.js");
    assert_eq!(basal_worker::engine::prelude_hash(), flow);
    assert_eq!(
        basal_worker::engine::codemode_prelude_hash(),
        PreludeHash::of(codemode)
    );
}

#[test]
fn codemode_caught_memory_exhaustion_is_sticky() {
    let report = run(request(
        "try { new ArrayBuffer(80 * 1024 * 1024); } catch (_) {} await tools.echo(4); return 4;",
    ));
    assert_eq!(
        report.result,
        ActivationResult::BudgetExhausted(BudgetKind::Memory)
    );
    assert!(report.calls.is_empty());
    let control = run(request("return new ArrayBuffer(1024 * 1024).byteLength;"));
    assert_eq!(value(&control), json!(1024 * 1024));
}

#[test]
fn codemode_caught_stack_exhaustion_is_sticky() {
    let report = run(request(
        "function f() { return f(); } try { f(); } catch (_) {} await tools.echo(4); return 4;",
    ));
    assert_eq!(
        report.result,
        ActivationResult::BudgetExhausted(BudgetKind::Stack)
    );
    assert!(report.calls.is_empty());
    let control = run(request(
        "function f(n) { return n ? f(n-1) + 1 : 0; } return f(10);",
    ));
    assert_eq!(value(&control), json!(10));
}

#[test]
fn codemode_tool_arguments_cap_is_inclusive_and_cannot_be_caught() {
    // A JSON string adds exactly two quotes to its ASCII payload.
    let exact = run(request(&format!(
        "return (await tools.echo('x'.repeat({}))).length;",
        MAX_VALUE_BYTES - 2
    )));
    assert_eq!(value(&exact), json!(MAX_VALUE_BYTES - 2));
    assert_eq!(exact.calls.len(), 1);
    assert_eq!(exact.calls[0].args.len(), MAX_VALUE_BYTES);
    let exceeded = run(request(&format!(
        "try {{ await tools.echo('x'.repeat({})); }} catch (_) {{}} return 4;",
        MAX_VALUE_BYTES - 1
    )));
    assert_eq!(
        exceeded.result,
        ActivationResult::Failed(Failure::ArgumentsTooLarge {
            bytes: (MAX_VALUE_BYTES + 1) as u64,
            cap: MAX_VALUE_BYTES as u64,
        })
    );
    assert!(
        exceeded.calls.is_empty(),
        "oversized input reached the parent"
    );
}

#[test]
fn codemode_js_cpu_budget_stops_loops() {
    let mut req = request("while (true) {}");
    req.budgets.js_time_micros = 10_000;
    let report = run(req);
    assert_eq!(
        report.result,
        ActivationResult::BudgetExhausted(BudgetKind::JsTime)
    );
    assert!(report.calls.is_empty());
    let control = run(request("let n=0; for (let i=0;i<1000;i++) n++; return n;"));
    assert_eq!(value(&control), json!(1000));
}

/// The sleeps a program asked the parent for, as their requested milliseconds.
fn sleeps(report: &Report) -> Vec<u64> {
    report
        .calls
        .iter()
        .map(|call| {
            assert_eq!(call.kind, CallKind::Primitive(Primitive::Sleep));
            call.args.as_str().parse().expect("sleep takes an integer")
        })
        .collect()
}

#[test]
fn codemode_sleep_takes_0_to_10000_ms_and_refuses_anything_else() {
    let report = run(request(
        r#"
        const slept = [];
        for (const ms of [0, 1, 10000]) slept.push(await sleep(ms));
        const refused = [];
        for (const ms of [-1, 10001, 1.5, NaN, Infinity, '5', undefined, null]) {
            try { await sleep(ms); refused.push('slept'); }
            catch (e) { refused.push(e instanceof RangeError ? e.message : String(e)); }
        }
        const fixed = ['sleep', 'waitFor'].map(name => {
            const d = Object.getOwnPropertyDescriptor(globalThis, name);
            return typeof d.value === 'function' && !d.writable && !d.configurable;
        });
        return [slept, refused, fixed];
    "#,
    ));
    let message = "sleep(ms) takes an integer from 0 to 10000 milliseconds";
    assert_eq!(
        value(&report),
        json!([[null, null, null], vec![message; 8], [true, true]])
    );
    assert_eq!(sleeps(&report), [0, 1, 10000]);
}

#[test]
fn codemode_wait_for_returns_the_first_truthy_value() {
    let report = run(request(
        r#"
        let n = 0;
        const sync = await waitFor(() => { n++; return n >= 3 ? {n} : 0; });
        let m = 0;
        const later = await waitFor(async () => { m++; return m >= 2 && 'ready'; }, {interval: 300});
        return [sync, later];
    "#,
    ));
    assert_eq!(value(&report), json!([{"n": 3}, "ready"]));
    assert_eq!(sleeps(&report), [500, 500, 300]);
}

#[test]
fn codemode_wait_for_propagates_what_the_condition_throws() {
    let report = run(request(
        r#"
        let n = 0;
        try {
            await waitFor(() => { n++; if (n === 2) { const e = new Error('boom'); e.code = 'mine'; throw e; } return false; });
            return 'returned';
        } catch (e) { return [e.message, e.code, n]; }
    "#,
    ));
    assert_eq!(value(&report), json!(["boom", "mine", 2]));
    assert_eq!(sleeps(&report), [500]);
}

#[test]
fn codemode_wait_for_raises_intervals_below_250_ms_to_250() {
    let report = run(request(
        r#"
        const out = [];
        for (const interval of [1, 0, 249]) {
            try { await waitFor(() => false, {timeout: 1000, interval}); out.push('returned'); }
            catch (e) { out.push([e.code, e.message]); }
        }
        try { await waitFor(() => false, {interval: -1}); } catch (e) { out.push(e instanceof RangeError); }
        return out;
    "#,
    ));
    let gave_up = json!([
        "wait_timeout",
        "waitFor gave up after 1000 ms and 5 attempts"
    ]);
    assert_eq!(
        value(&report),
        json!([gave_up.clone(), gave_up.clone(), gave_up, true])
    );
    assert_eq!(sleeps(&report), [250; 12]);
}

#[test]
fn codemode_wait_for_caps_the_timeout_at_30_seconds_and_names_its_attempts() {
    let report = run(request(
        r#"
        const out = [];
        let called = false;
        try { await waitFor(() => { called = true; }, {timeout: 30001}); }
        catch (e) { out.push([e instanceof RangeError, e.message, called]); }
        for (const options of [undefined, {timeout: 30000, interval: 10000}, {timeout: 30000, interval: 20000}, {timeout: 0}]) {
            try { await waitFor(() => false, options); out.push('returned'); }
            catch (e) { out.push([e.code, e.message]); }
        }
        return out;
    "#,
    ));
    assert_eq!(
        value(&report),
        json!([
            [
                true,
                "waitFor timeout must be an integer from 0 to 30000 milliseconds",
                false
            ],
            [
                "wait_timeout",
                "waitFor gave up after 30000 ms and 61 attempts"
            ],
            [
                "wait_timeout",
                "waitFor gave up after 30000 ms and 4 attempts"
            ],
            [
                "wait_timeout",
                "waitFor gave up after 30000 ms and 3 attempts"
            ],
            ["wait_timeout", "waitFor gave up after 0 ms and 1 attempt"]
        ])
    );
    let mut expected = vec![500; 60];
    // A 20 s interval is slept in sleeps of at most 10 s.
    expected.extend([10000; 3]);
    expected.extend([10000; 3]);
    assert_eq!(sleeps(&report), expected);
}
