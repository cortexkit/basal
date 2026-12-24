use super::*;
use std::sync::Mutex;

use cortexkit_role_step_transform_provider::vectors;
use serde_json::json;

/// Answers for the providers, and what they were asked.
struct Fake<F> {
    answer: F,
    asked: Mutex<Vec<(String, Value, Duration)>>,
}

impl<F: Fn(&str, &Value) -> Result<Value, &'static str>> HookCaller for Fake<F> {
    fn call(
        &self,
        provider: &str,
        request: Value,
        budget: Duration,
    ) -> Result<Value, &'static str> {
        let answer = (self.answer)(provider, &request);
        self.asked
            .lock()
            .unwrap()
            .push((provider.into(), request, budget));
        answer
    }
}

fn plan(items: Value, grants: Value) -> HookPlan {
    match HookPlan::decode(&json!({"plan_id":"plan-1","items":items,"user_grants":grants})) {
        Ok(plan) => plan,
        Err(error) => panic!("{error}"),
    }
}

fn item(provider: &str, subscriptions: Value) -> Value {
    json!({"provider":provider,"preset":"head","params":{"rule":provider},"subscriptions":subscriptions})
}

fn before(phase: &str, on_unavailable: &str) -> Value {
    json!({"hook":"pre_tool","phase":phase,"tools":["bash"],"ops":[],"on_unavailable":on_unavailable,"budget_ms":800})
}

fn after(ops: Value, on_unavailable: &str, reads: bool) -> Value {
    json!({"hook":"post_tool","tools":["bash"],"ops":ops,"on_unavailable":on_unavailable,"budget_ms":900,"reads_structured":reads})
}

fn grants(module: &str) -> Value {
    json!([{"module":module,"hook":"post_tool","tools":["bash"]}])
}

fn facts() -> CallFacts {
    CallFacts {
        run_id: "run-1".into(),
        call_id: "4".into(),
        call_key: "run-1:call:4".into(),
        tool: "bash".into(),
    }
}

type Asked = Vec<(String, Value, Duration)>;

fn ask_before(
    plan: &HookPlan,
    input: Value,
    answer: impl Fn(&str, &Value) -> Result<Value, &'static str>,
) -> (Before, Vec<Remark>, Asked) {
    let fake = Fake {
        answer,
        asked: Mutex::default(),
    };
    let (before, remarks) = HookChain {
        plan,
        caller: &fake,
        call: &facts(),
        stopped: &AtomicBool::new(false),
    }
    .before(input);
    (before, remarks, fake.asked.into_inner().unwrap())
}

fn ask_after(
    plan: &HookPlan,
    result: ToolAnswer,
    accepts: Option<&[Op]>,
    answer: impl Fn(&str, &Value) -> Result<Value, &'static str>,
) -> (After, Vec<Remark>, Asked) {
    let fake = Fake {
        answer,
        asked: Mutex::default(),
    };
    let (after, remarks) = HookChain {
        plan,
        caller: &fake,
        call: &facts(),
        stopped: &AtomicBool::new(false),
    }
    .after(result, accepts);
    (after, remarks, fake.asked.into_inner().unwrap())
}

fn result(value: Value) -> ToolAnswer {
    ToolAnswer::Result(serde_json::from_value(value).unwrap())
}

fn texts(remarks: &[Remark]) -> Vec<String> {
    remarks.iter().map(|remark| remark.text("bash")).collect()
}

fn value(after: After) -> Value {
    match after {
        After::Value(value) => value,
        After::Failed { message, .. } => panic!("failed: {message}"),
        After::Unavailable { provider } => panic!("{provider} was unavailable"),
        After::TooLong | After::Dropped => panic!("no answer"),
    }
}

fn pass(_: &str, _: &Value) -> Result<Value, &'static str> {
    Ok(json!({"answer":"pass"}))
}

/// Every planned subscription that the contract records as malformed ends the
/// decoding, by the contract's name for the problem.
#[test]
fn a_malformed_subscription_is_named_as_the_contract_names_it() {
    let file: Value = serde_json::from_str(vectors::file("subscriptions.json").unwrap()).unwrap();
    let decode = |subscription: &Value| {
        HookPlan::decode(&json!({"plan_id":"p","user_grants":[],"items":[
            item("first", json!([])),
            item("kestrel-rules", json!([before("validate", "pass"), subscription])),
        ]}))
        .map(|_| ())
    };
    let mut refused = 0;
    for case in file["planned"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        // These two are about a declaration, which a program's start hasn't.
        let problem = case["problem"]
            .as_str()
            .filter(|p| !matches!(*p, "subscription_loosened" | "subscription_missing"));
        let expected = problem.map_or(Ok(()), |problem| {
            refused += 1;
            Err(format!(
                "step_hooks.items[1] (kestrel-rules), subscription 1: {problem}"
            ))
        });
        assert_eq!(decode(&case["subscription"]), expected, "{name}");
    }
    assert!(refused >= 7, "{refused} malformed samples");
    for case in file["undecodable"].as_array().unwrap() {
        assert_eq!(
            decode(&case["subscription"]).unwrap_err(),
            "step_hooks.items[1] (kestrel-rules), subscription 1: malformed"
        );
    }
}

#[test]
fn an_unreadable_part_is_named_and_never_repeated() {
    let secret = "SECRET-7c1";
    let good = item("a", json!([before("validate", "refuse")]));
    let with = |field: &str, value: Value| {
        let mut hooks = json!({"plan_id":"p","items":[good.clone()],"user_grants":[]});
        hooks[field] = value;
        HookPlan::decode(&hooks).map(|_| ()).unwrap_err()
    };
    for (field, value, place) in [
        ("plan_id", json!([secret]), "step_hooks.plan_id"),
        ("items", json!({"a":secret}), "step_hooks.items"),
        (
            "user_grants",
            json!([{"module":"a","hook":secret,"tools":[]}]),
            "step_hooks.user_grants",
        ),
        (
            "user_grants",
            json!([{"module":"a","hook":"post_tool"}]),
            "step_hooks.user_grants",
        ),
        (
            "items",
            json!([{"provider":"a","params":secret,"subscriptions":[]}]),
            "items[0] (a)",
        ),
        (
            "items",
            json!([{"provider":"a","preset":[secret],"subscriptions":[]}]),
            "items[0] (a)",
        ),
        ("items", json!([{"provider":"a"}]), "items[0] (a)"),
        (
            "items",
            json!([{"provider":format!("a {secret}"),"subscriptions":[]}]),
            "items[0]",
        ),
        (
            "items",
            json!([item(
                "a",
                json!([{"hook":secret,"ops":[],"on_unavailable":"pass","budget_ms":1}])
            )]),
            "items[0] (a), subscription 0: unknown_value",
        ),
        (
            "items",
            json!([item(
                "a",
                json!([{"hook":"pre_tool","phase":secret,"ops":[],"on_unavailable":"pass","budget_ms":1}])
            )]),
            "items[0] (a), subscription 0: unknown_value",
        ),
        (
            "items",
            json!([item(
                "a",
                json!([{"hook":"post_tool","ops":[secret],"on_unavailable":"pass","budget_ms":1}])
            )]),
            "items[0] (a), subscription 0: unknown_value",
        ),
        (
            "items",
            json!([item(
                "a",
                json!([{"hook":"post_tool","ops":[],"on_unavailable":secret,"budget_ms":1}])
            )]),
            "items[0] (a), subscription 0: unknown_value",
        ),
        (
            "items",
            json!([item(
                "a",
                json!([{"hook":"post_tool","ops":[],"on_unavailable":"pass","budget_ms":secret}])
            )]),
            "items[0] (a), subscription 0: malformed",
        ),
    ] {
        let error = with(field, value);
        assert!(error.contains(place), "{error}");
        assert!(!error.contains(secret), "{error}");
    }
    assert!(HookPlan::decode(&Value::Null).is_err());
}

/// Every recorded answer to a hook around a tool call has the effect that the
/// contract gives it: one that isn't allowed is no answer at all.
#[test]
fn a_recorded_answer_counts_only_where_the_contract_allows_it() {
    let file: Value = serde_json::from_str(vectors::file("hook-answers.json").unwrap()).unwrap();
    let mut seen = 0;
    for case in file["checks"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let request = &case["request"];
        let subscription = |phase: Value| {
            let mut subscription = json!({"hook":request["hook"],"ops":case["subscribed_ops"],
                "on_unavailable":"refuse","budget_ms":100});
            if !phase.is_null() {
                subscription["phase"] = phase;
            }
            subscription
        };
        let answer = |_: &str, _: &Value| Ok(case["answer"].clone());
        let allowed = case["problem"].is_null();
        match request["hook"].as_str().unwrap() {
            "pre_tool" if request["phase"] != "approve" => {
                let mut subscription = subscription(request["phase"].clone());
                // The recorded one for `ops` can't be planned on this hook.
                subscription["ops"] = json!([]);
                let plan = plan(json!([item("p", json!([subscription]))]), json!([]));
                let (before, _, _) = ask_before(&plan, request["input"].clone(), answer);
                assert_eq!(
                    !matches!(before, Before::Unavailable { .. }),
                    allowed,
                    "{name}"
                );
            }
            "post_tool" => {
                let mut subscription = subscription(Value::Null);
                let reads = request.get("structured").is_some()
                    || request["structured_omitted"] == true
                    || case["subscribed_ops"]
                        .as_array()
                        .unwrap()
                        .contains(&json!("replace_structured"));
                subscription["reads_structured"] = json!(reads);
                let plan = plan(json!([item("p", json!([subscription]))]), grants("p"));
                let mut answered = json!({"content":[{"type":"text","text":request["blocks"][0]}]});
                if let Some(data) = request.get("structured") {
                    answered["structuredContent"] = data.clone();
                }
                let accepts: Option<Vec<Op>> = case
                    .get("tool_result_ops")
                    .map(|ops| serde_json::from_value(ops.clone()).unwrap());
                let (after, _, _) = ask_after(&plan, result(answered), accepts.as_deref(), answer);
                assert_eq!(
                    !matches!(after, After::Unavailable { .. }),
                    allowed,
                    "{name}"
                );
            }
            _ => continue,
        }
        seen += 1;
    }
    assert!(seen >= 18, "only {seen} of the samples were replayed");
}

#[test]
fn a_result_goes_by_the_providers_in_the_contracts_order() {
    let file: Value = serde_json::from_str(vectors::file("subscriptions.json").unwrap()).unwrap();
    let mut seen = 0;
    for case in file["order"].as_array().unwrap() {
        if case["hook"] != "post_tool" {
            continue;
        }
        seen += 1;
        let providers: Vec<&str> = case["providers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p.as_str().unwrap())
            .collect();
        let subscription =
            json!({"hook":"post_tool","ops":["append"],"on_unavailable":"refuse","budget_ms":1});
        let items: Vec<Value> = providers
            .iter()
            .map(|provider| item(provider, json!([subscription])))
            .collect();
        let plan = plan(json!(items), case["user_grants"].clone());
        let order: Vec<&str> = plan
            .matching(&Hook::PostTool, None, case["tool"].as_str().unwrap())
            .iter()
            .map(|step| step.item.provider.as_str())
            .collect();
        let expected: Vec<&str> = case["order"]
            .as_array()
            .unwrap()
            .iter()
            .map(|index| providers[index.as_u64().unwrap() as usize])
            .collect();
        assert_eq!(order, expected, "{}", case["name"]);
    }
    assert!(seen >= 3);
}

#[test]
fn a_call_is_changed_first_and_then_checked_as_it_would_go_out() {
    let plan = plan(
        json!([
            item(
                "late",
                json!([before("validate", "refuse"), before("mutate", "refuse")])
            ),
            item("early", json!([before("mutate", "refuse")])),
            item(
                "other",
                json!([{"hook":"pre_tool","phase":"validate","tools":["read"],"ops":[],
                "on_unavailable":"refuse","budget_ms":800}])
            ),
        ]),
        json!([]),
    );
    let (before, remarks, asked) = ask_before(&plan, json!({"command":"a"}), |_, request| {
        Ok(match request["phase"].as_str().unwrap() {
            "mutate" => {
                let command = format!("{}!", request["input"]["command"].as_str().unwrap());
                json!({"answer":"mutate","input":{"command":command}})
            }
            _ => json!({"answer":"pass"}),
        })
    });
    let Before::Go {
        changed: Some((input, by)),
    } = before
    else {
        panic!("the changed call may go");
    };
    assert_eq!(input, json!({"command":"a!!"}));
    assert_eq!(by, ["late", "early"]);
    assert!(remarks.is_empty());
    let seen: Vec<_> = asked
        .iter()
        .map(|(provider, request, _)| {
            (
                provider.as_str(),
                request["phase"].as_str().unwrap(),
                request["input"]["command"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            ("late", "mutate", "a"),
            ("early", "mutate", "a!"),
            ("late", "validate", "a!!")
        ]
    );
    assert_eq!(
        asked[0].1,
        json!({"hook":"pre_tool","phase":"mutate","step_id":"run-1","tool":"bash",
            "tool_call_id":"4","input":{"command":"a"},"plan_id":"plan-1","preset":"head",
            "params":{"rule":"late"}}),
        "no call key, trace or message goes along before the call"
    );
    assert_eq!(asked[0].2, Duration::from_millis(800));
}

#[test]
fn a_budget_is_at_most_thirty_seconds() {
    let mut long = before("validate", "refuse");
    long["budget_ms"] = json!(3_600_000);
    let plan = plan(json!([item("p", json!([long]))]), json!([]));
    let (_, _, asked) = ask_before(&plan, json!({}), pass);
    assert_eq!(asked[0].2, Duration::from_secs(30));
}

#[test]
fn an_unavailable_check_before_a_call_goes_by_its_rule() {
    for (rule, goes) in [("refuse", false), ("pass", true)] {
        let plan = plan(
            json!([
                item("first", json!([before("validate", rule)])),
                item("second", json!([before("validate", "refuse")])),
            ]),
            json!([]),
        );
        let (before, remarks, asked) =
            ask_before(&plan, json!({"command":"a"}), |provider, request| {
                if provider == "first" {
                    Err("timed_out")
                } else {
                    pass(provider, request)
                }
            });
        if goes {
            assert!(matches!(before, Before::Go { changed: None }));
            assert_eq!(asked.len(), 2);
            assert_eq!(
                texts(&remarks),
                ["The check `first` didn't answer for `bash`, and its rule lets the call through."]
            );
        } else {
            assert!(matches!(before, Before::Unavailable { provider } if provider == "first"));
            assert_eq!(asked.len(), 1);
        }
    }
}

#[test]
fn nobody_is_asked_once_the_program_has_ended() {
    let plan = plan(
        json!([
            item(
                "first",
                json!([before("mutate", "refuse"), after(json!([]), "refuse", true)])
            ),
            item(
                "second",
                json!([before("mutate", "refuse"), after(json!([]), "refuse", true)])
            ),
        ]),
        json!([]),
    );
    let stopped = AtomicBool::new(false);
    let fake = Fake {
        answer: |_: &str, _: &Value| {
            stopped.store(true, Ordering::SeqCst);
            Ok(json!({"answer":"pass"}))
        },
        asked: Mutex::default(),
    };
    let facts = facts();
    let chain = HookChain {
        plan: &plan,
        caller: &fake,
        call: &facts,
        stopped: &stopped,
    };
    assert!(matches!(chain.before(json!({})).0, Before::Dropped));
    assert_eq!(fake.asked.lock().unwrap().len(), 1);
    stopped.store(false, Ordering::SeqCst);
    let after = chain.after(ToolAnswer::Value(json!(1)), None).0;
    assert!(matches!(after, After::Dropped));
    assert_eq!(fake.asked.lock().unwrap().len(), 2);
}

/// The table of what becomes of a result's data.
#[test]
fn a_program_gets_data_only_if_every_check_has_read_it() {
    const TEXT: &str = "one\ntwo";
    let data = json!({"token":"key"});
    let hidden = json!({"token":"[hidden]"});
    let replace_text = json!({"answer":"ops","ops":[{"op":"replace","block":0,"value":"ONE"}]});
    let replace_data = json!({"answer":"ops","ops":[{"op":"replace_structured","value":hidden}]});
    let remove_data = json!({"answer":"ops","ops":[{"op":"replace_structured"}]});
    let pass = json!({"answer":"pass"});
    let unread = "`bash` gave its text only, because a check on it doesn't read data.";
    let through = "The check `p` didn't answer for `bash`, and its rule lets the call through.";
    let ops = json!(["append", "replace", "replace_structured"]);
    let text_ops = json!(["append", "replace"]);
    for (name, reads, answer, expected, report) in [
        (
            "read, nothing replaced",
            true,
            Some(&pass),
            data.clone(),
            None,
        ),
        (
            "read, text replaced",
            true,
            Some(&replace_text),
            data.clone(),
            None,
        ),
        (
            "read, data replaced",
            true,
            Some(&replace_data),
            hidden.clone(),
            None,
        ),
        (
            "read, data removed",
            true,
            Some(&remove_data),
            json!(TEXT),
            None,
        ),
        ("not read", false, Some(&pass), json!(TEXT), Some(unread)),
        (
            "not read, text replaced",
            false,
            Some(&replace_text),
            json!("ONE\ntwo"),
            Some(unread),
        ),
        (
            "unavailable under pass",
            true,
            None,
            json!(TEXT),
            Some(through),
        ),
    ] {
        let subscription = after(
            if reads { ops.clone() } else { text_ops.clone() },
            "pass",
            reads,
        );
        for failed in [false, true] {
            let plan = plan(json!([item("p", json!([subscription]))]), grants("p"));
            let mut answered = json!({"content":[{"type":"text","text":"one"},
                {"type":"text","text":"two"}],"structuredContent":data});
            if failed {
                answered["isError"] = json!(true);
                answered["errorCode"] = json!("no_such_file");
            }
            let (after, remarks, _) = ask_after(&plan, result(answered), None, |_, _| {
                answer.cloned().ok_or("timed_out")
            });
            assert_eq!(texts(&remarks), Vec::from_iter(report), "{name}");
            if failed {
                let After::Failed {
                    code,
                    message,
                    detail,
                } = after
                else {
                    panic!("{name}: an error stays one");
                };
                assert_eq!(code.as_deref(), Some("no_such_file"));
                assert!(message.ends_with("\ntwo"), "{name}: {message}");
                assert_eq!(
                    detail,
                    expected.is_object().then(|| expected.clone()),
                    "{name}"
                );
            } else {
                assert_eq!(value(after), expected, "{name}");
            }
        }
    }
}

#[test]
fn the_strictest_of_several_checks_decides() {
    let plan = plan(
        json!([
            item("reader", json!([after(json!([]), "refuse", true)])),
            item("texts", json!([after(json!([]), "refuse", false)])),
        ]),
        json!([]),
    );
    let answered =
        || result(json!({"content":[{"type":"text","text":"t"}],"structuredContent":{"a":1}}));
    let (after, _, asked) = ask_after(&plan, answered(), None, pass);
    assert_eq!(value(after), json!("t"));
    assert_eq!(
        asked[0].1,
        json!({"hook":"post_tool","step_id":"run-1","tool":"bash","tool_call_id":"4",
            "call_key":"run-1:call:4","blocks":["t"],"is_error":false,"structured":{"a":1},
            "plan_id":"plan-1","preset":"head","params":{"rule":"reader"}})
    );
    assert_eq!(asked[1].1.get("structured"), None);
    assert_eq!(asked[1].1.get("structured_omitted"), None);
}

#[test]
fn data_too_large_for_a_check_stays_away_from_the_program() {
    let plan = plan(
        json!([item("p", json!([after(json!([]), "refuse", true)]))]),
        json!([]),
    );
    let large = "x".repeat(1024 * 1024);
    let answered =
        json!({"content":[{"type":"text","text":"short"}],"structuredContent":{"a":large}});
    let (after, remarks, asked) = ask_after(&plan, result(answered), None, pass);
    assert_eq!(value(after), json!("short"));
    assert_eq!(asked[0].1["structured_omitted"], true);
    assert_eq!(asked[0].1.get("structured"), None);
    assert_eq!(
        texts(&remarks),
        ["`bash` gave its text only, because its data was too large for a check on it."]
    );
}

#[test]
fn text_past_the_bound_is_missing_for_the_program_too() {
    let plan = plan(
        json!([item("p", json!([after(json!(["append"]), "refuse", true)]))]),
        json!([]),
    );
    let long = "x".repeat(3 * 1024 * 1024);
    let answered = json!({"content":[{"type":"text","text":long}]});
    let (after, remarks, asked) = ask_after(&plan, result(answered), None, |_, _| {
        Ok(json!({"answer":"ops","ops":[{"op":"append","block":0,"text":"\nnote"}]}))
    });
    let seen = asked[0].1["blocks"][0].as_str().unwrap().len();
    let omitted = asked[0].1["cut"]["bytes_omitted"].as_u64().unwrap() as usize;
    assert_eq!(seen + omitted, long.len());
    let got = value(after);
    let got = got.as_str().unwrap();
    assert!(got.ends_with("x\nnote"));
    assert!(
        got.len() - "\nnote".len() <= seen,
        "more than the check saw"
    );
    assert_eq!(
        texts(&remarks),
        [
            "`bash` gave the first 1.0 MiB of 3.0 MiB, because a check can't read more.",
            "A check on `bash` added: \nnote"
        ]
    );
}

#[test]
fn a_plain_json_answer_is_one_block_and_comes_back_as_it_was() {
    let answer = json!({"rows":[1,2],"alt":"a \"picture\""});
    let ask = |reads: bool, reply: Value| {
        let plan = plan(
            json!([item(
                "p",
                json!([after(json!(["append", "replace"]), "refuse", reads)])
            )]),
            grants("p"),
        );
        ask_after(
            &plan,
            ToolAnswer::Value(answer.clone()),
            None,
            move |_, _| Ok(reply.clone()),
        )
    };
    for reads in [false, true] {
        let (after, remarks, asked) = ask(reads, json!({"answer":"pass"}));
        assert_eq!(value(after), answer);
        assert!(remarks.is_empty());
        assert_eq!(asked[0].1["blocks"], json!([answer.to_string()]));
        assert_eq!(asked[0].1.get("structured"), None);
        assert_eq!(asked[0].1.get("structured_omitted"), None);
    }
    let (after, _, _) = ask(
        true,
        json!({"answer":"ops","ops":[{"op":"replace","block":0,"value":"{}"}]}),
    );
    assert_eq!(value(after), json!("{}"), "text, no longer data");
    let same =
        json!({"answer":"ops","ops":[{"op":"replace","block":0,"value":answer.to_string()}]});
    assert_eq!(value(ask(true, same).0), answer);
}

#[test]
fn a_refusals_other_detail_reaches_nobody() {
    let plan = plan(
        json!([item(
            "p",
            json!([after(json!(["replace"]), "refuse", true)])
        )]),
        grants("p"),
    );
    for (detail, kept) in [
        (json!({"reason":"busy"}), Some(json!({"reason":"busy"}))),
        (json!(["SECRET"]), None),
        (json!("SECRET"), None),
    ] {
        let refused = ToolAnswer::Refused {
            message: "no key-1".into(),
            detail: Some(detail),
        };
        let (after, _, asked) = ask_after(&plan, refused, None, |_, _| {
            Ok(json!({"answer":"ops","ops":[{"op":"replace","block":0,"value":"no [key]"}]}))
        });
        let After::Failed {
            code,
            message,
            detail,
        } = after
        else {
            panic!("a refusal stays one");
        };
        assert_eq!((code, message.as_str()), (None, "no [key]"));
        assert_eq!(detail, kept);
        assert_eq!(asked[0].1["is_error"], true);
        assert!(!asked[0].1.to_string().contains("SECRET"));
    }
}

/// A replaced text can also stand in a picture's description, which no
/// provider sees.
#[test]
fn a_replaced_text_doesnt_come_back_by_another_way() {
    let plan = plan(
        json!([
            item("notes", json!([after(json!(["append"]), "refuse", true)])),
            item("mask", json!([after(json!(["replace"]), "refuse", true)])),
        ]),
        grants("mask"),
    );
    let answered = result(json!({"content":[
        {"type":"text","text":"SECRET"},
        {"type":"image","mimeType":"image/png","data":"aGk=","width":1,"height":1,"alt":"SECRET"}]}));
    let (after, remarks, asked) = ask_after(&plan, answered, None, |provider, _| {
        Ok(if provider == "notes" {
            json!({"answer":"ops","ops":[{"op":"append","block":0,"text":" is SECRET"}]})
        } else {
            json!({"answer":"ops","ops":[{"op":"replace","block":0,"value":"[hidden]"}]})
        })
    });
    assert_eq!(value(after), json!("[hidden]"));
    assert_eq!(asked[1].1["blocks"], json!(["SECRET is SECRET"]));
    assert!(
        remarks.is_empty(),
        "the note went with the text: {:?}",
        texts(&remarks)
    );
}

#[test]
fn an_unavailable_check_of_a_result_withholds_it_under_refuse() {
    let plan = plan(
        json!([
            item("notes", json!([after(json!(["append"]), "refuse", true)])),
            item("mask", json!([after(json!(["replace"]), "refuse", true)])),
        ]),
        // Without the person's permission a replacement is no valid answer.
        json!([]),
    );
    let (after, remarks, _) = ask_after(
        &plan,
        ToolAnswer::Value(json!("SECRET")),
        None,
        |provider, _| {
            Ok(if provider == "notes" {
                json!({"answer":"ops","ops":[{"op":"append","block":0,"text":"SECRET"}]})
            } else {
                json!({"answer":"ops","ops":[{"op":"replace","block":0,"value":"[hidden]"}]})
            })
        },
    );
    assert!(matches!(after, After::Unavailable { provider } if provider == "mask"));
    assert!(remarks.is_empty());
}

#[test]
fn a_long_note_is_cut_in_the_report_and_not_in_the_result() {
    let plan = plan(
        json!([item(
            "p",
            json!([after(json!(["prepend"]), "refuse", true)])
        )]),
        json!([]),
    );
    let note = "é".repeat(2_000);
    let (after, remarks, _) = ask_after(
        &plan,
        result(json!({"content":[{"type":"text","text":"t"}]})),
        None,
        |_, _| Ok(json!({"answer":"ops","ops":[{"op":"prepend","block":0,"text":note}]})),
    );
    assert_eq!(value(after), json!(format!("{note}t")));
    let report = &texts(&remarks)[0];
    assert_eq!(
        *report,
        format!("A check on `bash` added: {}…", "é".repeat(512))
    );
}

#[test]
fn a_result_without_text_has_no_blocks() {
    let plan = plan(
        json!([item("p", json!([after(json!([]), "refuse", true)]))]),
        json!([]),
    );
    let (after, _, asked) = ask_after(
        &plan,
        result(json!({"content":[],"structuredContent":{"n":1}})),
        None,
        pass,
    );
    assert_eq!(value(after), json!({"n":1}));
    assert_eq!(asked[0].1["blocks"], json!([]));
}
