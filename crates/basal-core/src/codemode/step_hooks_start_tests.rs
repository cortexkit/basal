//! The start of a program whose session has plugins that check tool calls.

use super::*;

const SAMPLES: [(&str, &str); 7] = [
    (
        "approval",
        include_str!("../../../../test-vectors/codemode-step-hooks-v1/open-reply-approval.json"),
    ),
    (
        "fonso-checked",
        include_str!(
            "../../../../test-vectors/codemode-step-hooks-v1/open-reply-fonso-checked.json"
        ),
    ),
    (
        "fonso-unchecked",
        include_str!(
            "../../../../test-vectors/codemode-step-hooks-v1/open-reply-fonso-unchecked.json"
        ),
    ),
    (
        "no-hooks",
        include_str!("../../../../test-vectors/codemode-step-hooks-v1/open-reply-no-hooks.json"),
    ),
    (
        "result-hook-with-grant",
        include_str!(
            "../../../../test-vectors/codemode-step-hooks-v1/open-reply-result-hook-with-grant.json"
        ),
    ),
    (
        "two-providers",
        include_str!(
            "../../../../test-vectors/codemode-step-hooks-v1/open-reply-two-providers.json"
        ),
    ),
    (
        "worker",
        include_str!("../../../../test-vectors/codemode-step-hooks-v1/open-reply-worker.json"),
    ),
];

fn sample(name: &str) -> Value {
    let (_, text) = SAMPLES.iter().find(|(sample, _)| *sample == name).unwrap();
    serde_json::from_str(text).unwrap()
}

fn admit(f: &Fixture, reply: Value) -> Admission {
    *f.core.recorded.lock().unwrap() = Some(reply);
    describe(&f.host, "a1", json!({"run_id":"a1","agent_id":HEAD}), None);
    f.admit("a1", RunCaller::Agent(HEAD), "head:1")
}

/// Everything the store has, as text.
fn stored(f: &Fixture) -> String {
    f.store
        .store
        .read(|conn| {
            let rows = |sql: &str| {
                conn.query_row(sql, [], |row| {
                    (0..row.as_ref().column_count())
                        .map(|index| {
                            Ok(match row.get_ref(index)? {
                                rusqlite::types::ValueRef::Text(text) => {
                                    String::from_utf8_lossy(text).into_owned()
                                }
                                other => format!("{other:?}"),
                            })
                        })
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
            };
            let runs = rows("SELECT * FROM codemode_runs")?;
            let scopes = rows("SELECT * FROM codemode_scopes")?;
            Ok([runs, scopes].concat().join("\n"))
        })
        .unwrap()
}

/// Every recorded reply starts a program that has the tools of its catalog,
/// asks the plugins of its plan, and knows the tools that were left out.
#[test]
fn a_program_starts_with_each_recorded_reply() {
    for (name, text) in SAMPLES {
        let reply: Value = serde_json::from_str(text).unwrap();
        let f = Fixture::new();
        let Admission::Admitted {
            start: Some(start), ..
        } = admit(&f, reply.clone())
        else {
            panic!("{name}: not started");
        };
        let tools: Vec<_> = reply["catalog"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["tool"].as_str().unwrap())
            .collect();
        assert_eq!(Vec::from_iter(start.tools.keys()), tools, "{name}");
        let items = reply["step_hooks"]["items"].as_array();
        let providers: BTreeSet<&str> = items
            .into_iter()
            .flatten()
            .map(|item| item["provider"].as_str().unwrap())
            .collect();
        match &start.checks {
            None => assert!(items.is_none(), "{name}"),
            Some(checks) => {
                assert_eq!(checks.plan.providers(), providers, "{name}");
                let subscriptions: usize = items
                    .unwrap()
                    .iter()
                    .map(|item| item["subscriptions"].as_array().unwrap().len())
                    .sum();
                assert_eq!(checks.plan.subscriptions(), subscriptions, "{name}");
                // The tool's own list says what may be done to its results.
                assert_eq!(checks.accepts("read").map(<[_]>::len), Some(1));
            }
        }
        // The run's scope lets Basal reach the plugins, and gives the program
        // none of their tools.
        for provider in providers {
            assert!(start.scope.targets.contains(provider), "{name}: {provider}");
            assert!(start.tools.values().all(|tool| tool.module != provider));
        }
        let omitted = reply["omitted_tools"].as_array();
        assert_eq!(
            start.unavailable.len(),
            omitted.map_or(0, Vec::len),
            "{name}"
        );
        for tool in omitted.into_iter().flatten() {
            let unavailable = &start.unavailable[tool["tool"].as_str().unwrap()];
            let refusal = unavailable.refusal.as_ref().unwrap();
            assert_eq!(refusal.code, tool["code"].as_str().unwrap());
            assert_eq!(refusal.message, tool["message"].as_str().unwrap());
            assert_eq!(unavailable.module, tool["module"].as_str().unwrap());
        }
        let stored = stored(&f);
        assert!(stored.contains("rs-a1"), "{stored}");
        assert!(!stored.contains("guarded"), "{name}: parameters are stored");
        assert!(!stored.contains("kestrel-rules"), "{name}: {stored}");
    }
}

/// The checks of the recorded plans, by the tools they are about.
#[test]
fn a_recorded_plan_covers_the_tools_it_names() {
    let plan = |name: &str| {
        super::super::HookPlan::decode(&sample(name)["step_hooks"])
            .unwrap_or_else(|error| panic!("{name}: {error}"))
    };
    let checked = plan("fonso-checked");
    for tool in ["bash", "write", "edit"] {
        assert!(checked.checks_call(tool));
        assert!(!checked.checks_result(tool));
    }
    assert!(!checked.checks_call("read"));
    let approval = plan("approval");
    for tool in ["bash", "nest_sweep", "edit"] {
        assert!(approval.asks_a_person(tool), "{tool}");
    }
    assert!(!approval.asks_a_person("write"));
    assert!(approval.checks_call("write"));
    let two = plan("two-providers");
    assert!(two.checks_call("bash") && two.checks_result("bash"));
}

#[test]
fn a_program_with_an_unreadable_check_doesnt_start() {
    const SECRET: &str = "marker-in-params";
    let wrong = |pointer: &str, value: Value| {
        let mut reply = sample("fonso-checked");
        reply["step_hooks"]["items"][0]["params"]["nests"] = json!(SECRET);
        *reply.pointer_mut(pointer).unwrap() = value;
        reply
    };
    let subscription = "/step_hooks/items/0/subscriptions/0";
    for (reply, item) in [
        (
            wrong(&format!("{subscription}/hook"), json!("pre_dream")),
            "step_hooks.items[0] (kestrel-rules), subscription 0: unknown_value",
        ),
        (
            wrong(&format!("{subscription}/phase"), json!("ponder")),
            "step_hooks.items[0] (kestrel-rules), subscription 0: unknown_value",
        ),
        (
            wrong(&format!("{subscription}/on_unavailable"), json!("shrug")),
            "step_hooks.items[0] (kestrel-rules), subscription 0: unknown_value",
        ),
        (
            wrong(&format!("{subscription}/budget_ms"), json!("soon")),
            "step_hooks.items[0] (kestrel-rules), subscription 0: malformed",
        ),
        (
            wrong("/step_hooks/user_grants", json!({})),
            "step_hooks.user_grants",
        ),
        (wrong("/step_hooks", json!(null)), "step_hooks"),
    ] {
        let f = Fixture::new();
        let admission = admit(&f, reply);
        let Admission::Admitted { run, start: None } = &admission else {
            panic!("{item}: the program started: {admission:?}");
        };
        let error = run.error.as_ref().unwrap();
        assert!(error.message.contains(item), "{}", error.message);
        assert!(
            error.message.starts_with("The program did not start"),
            "{}",
            error.message
        );
        failed(admission, "step_hooks_unsupported");
        assert_eq!(
            f.core.closes.lock().unwrap().len(),
            1,
            "its scope is closed"
        );
        assert!(!stored(&f).contains(SECRET));
    }
}

#[test]
fn a_plan_with_nobody_to_ask_is_no_plan() {
    let mut reply = sample("fonso-checked");
    for items in [
        json!([]),
        json!([{"provider":"kestrel-rules","subscriptions":[]}]),
    ] {
        reply["step_hooks"]["items"] = items;
        let f = Fixture::new();
        let Admission::Admitted {
            start: Some(start), ..
        } = admit(&f, reply.clone())
        else {
            panic!("not started");
        };
        assert!(start.checks.is_none());
    }
}

/// A tool that was left out is named by the same rule as one that wasn't, and
/// never takes the name of one that the program has.
#[test]
fn a_left_out_tool_never_hides_another() {
    let mut reply = sample("no-hooks");
    let left_out = |tool: &str| json!({"tool":tool,"module":"other","code":"step_hook_approval","message":"no"});
    reply["omitted_tools"] = json!([
        left_out("bash"),
        left_out("notion-search"),
        left_out("constructor")
    ]);
    let f = Fixture::new();
    let Admission::Admitted {
        start: Some(start), ..
    } = admit(&f, reply)
    else {
        panic!("not started");
    };
    assert_eq!(start.tools["bash"].module, "kestrel-files");
    assert_eq!(Vec::from_iter(start.unavailable.keys()), ["notion_search"]);
}
