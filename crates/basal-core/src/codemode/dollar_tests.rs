use super::*;
use cortexkit_llm_tools::{errors, extract};

fn fixture(cap: f64, tagged: bool) -> Fixture {
    let f = Fixture::new();
    f.catalog.set_op(
        "provider",
        "classify_alias",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    if tagged {
        f.catalog.set_tool_contract(
            "provider",
            "classify_alias",
            json!({
            "capabilities":[cortexkit_llm_tools::classify::TAG]}),
        );
    }
    f.start(
        &[(
            "llm_classify",
            "provider",
            "classify_alias",
            cortexkit_llm_tools::classify::input_schema(),
        )],
        Limits {
            model_cost_usd: cap,
            ..Limits::default()
        },
        100_000,
    );
    assert!(matches!(
        f.parent.recv_timeout(TIMEOUT).unwrap(),
        ParentMessage::Activate(_)
    ));
    f
}

fn input() -> Value {
    let vectors: Value = serde_json::from_str(cortexkit_llm_tools::vectors::CLASSIFY).unwrap();
    vectors["valid_requests"][0]["value"].clone()
}

fn spent(f: &Fixture) -> f64 {
    f.save();
    f.host
        .store
        .read(|c| crate::classify_cost::spent(c, "program", "r"))
        .unwrap()
}

#[test]
fn program_classify_clamps_and_supplies_remaining_dollars() {
    let f = fixture(0.30, true);
    for (pos, omit) in [(0, false), (1, true)] {
        let mut args = input();
        if omit {
            args.as_object_mut().unwrap().remove("max_cost_usd");
        } else {
            args["max_cost_usd"] = json!(1);
        }
        f.issue(pos, "llm_classify", args);
        let attempt = f.attempt();
        assert_eq!(attempt.input["max_cost_usd"], json!(0.30));
        attempt
            .reply
            .send(Err(WireError::Refused {
                code: "cost_unpriceable".into(),
                message: "no price".into(),
            }))
            .unwrap();
        assert_eq!(f.delivery().settlement, Settlement::Rejected);
    }
    assert_eq!(spent(&f), 0.0);
    f.cleanup(true);
}

#[test]
fn a_call_that_a_restarting_module_never_got_is_free_and_retryable() {
    let f = fixture(0.30, true);
    f.issue(0, "llm_classify", input());
    let refusal = FlowRefusal::new(RefusalReason::ModuleReloading, "provider", "classify_alias");
    f.attempt()
        .reply
        .send(Err(WireError::Typed(refusal)))
        .unwrap();
    let value = parse(f.delivery().value.as_str()).unwrap();
    assert_eq!(value["outcome"], "tool_unavailable");
    assert_eq!(value["code"], "tool_unavailable");
    assert_eq!(
        value["message"],
        "the module is restarting; the call was not sent"
    );
    assert_eq!(
        value["detail"],
        json!({"reason":"provider_unavailable","module":"provider","retryable":true})
    );
    assert_eq!(spent(&f), 0.0);
    f.cleanup(true);
}

#[test]
fn a_refused_route_costs_nothing_and_keeps_the_refusal() {
    let f = fixture(0.30, true);
    let detail = json!({"waiting_for":["provider"]});
    // The provider's words stay. If it refused the program as such, the message
    // also says so and names the provider, because no warning did before.
    for (position, (code, message)) in [
        ("route_table_full", "no"),
        (
            "run_parent_unavailable",
            "no\nprovider did not accept this program, so the call was not sent. Trying again may succeed.",
        ),
        (
            "target_agent_run_unsupported",
            "no\nprovider does not accept this program, so the call was not sent.",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        f.issue(position as u64, "llm_classify", input());
        f.attempt()
            .reply
            .send(Err(WireError::RouteRefused {
                code: code.into(),
                message: "no".into(),
                detail: Some(detail.clone()),
            }))
            .unwrap();
        let value = parse(f.delivery().value.as_str()).unwrap();
        assert_eq!(value["outcome"], "tool_unavailable");
        assert_eq!(value["code"], code);
        assert_eq!(value["message"], message);
        assert_eq!(value["detail"], detail);
    }
    assert_eq!(spent(&f), 0.0);
    f.cleanup(true);
}

#[test]
fn program_classify_exhausted_dollars_never_send() {
    let f = fixture(0.0, true);
    f.issue(0, "llm_classify", input());
    let delivery = f.delivery();
    let value = parse(delivery.value.as_str()).unwrap();
    assert_eq!(value["code"], "budget_exhausted");
    assert_eq!(value["budget"], "model_cost_usd");
    assert!(f.attempts.try_recv().is_err());
    f.cleanup(true);
}

/// Calls made together reserve in the order the program made them. One that
/// gets no money is refused alone, and money that an answered call did not use
/// is there for a call made after that answer.
#[test]
fn calls_made_together_share_the_money_and_only_the_one_without_any_is_refused() {
    let f = fixture(0.30, true);
    f.only_the_programs_steps_write();
    let ask = |position: u64, ceiling: f64| {
        let mut args = input();
        args["max_cost_usd"] = json!(ceiling);
        f.issue(position, "llm_classify", args);
    };
    let near = |value: &Value, expected: f64| {
        assert!((value.as_f64().unwrap() - expected).abs() < 1e-9, "{value}");
    };
    ask(0, 0.10);
    ask(1, 1.0);
    ask(2, 0.10);
    f.blocked(&[0, 1, 2]);
    let refused = f.delivery();
    assert_eq!(refused.position, 2);
    let value = parse(refused.value.as_str()).unwrap();
    assert_eq!(value["code"], "budget_exhausted");
    assert_eq!(value["outcome"], "refused");
    let mut sent = [f.attempt(), f.attempt()];
    sent.sort_by_key(|attempt| attempt.key != store::call_key("r", 0));
    near(&sent[0].input["max_cost_usd"], 0.10);
    near(&sent[1].input["max_cost_usd"], 0.20);
    near(&json!(spent(&f)), 0.30);
    for (attempt, cost) in sent.iter().zip([0.05, 0.20]) {
        attempt.reply.send(Ok(json!({"cost_usd":cost}))).unwrap();
        assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    }
    ask(3, 1.0);
    f.blocked(&[3]);
    let last = f.attempt();
    near(&last.input["max_cost_usd"], 0.05);
    last.reply.send(Ok(json!({"cost_usd":0.01}))).unwrap();
    f.delivery();
    f.finish("null");
    let result = f.terminal();
    near(&result["budgets"]["model_cost_usd"]["spent"], 0.26);
    let calls = f.calls();
    assert_eq!(calls[2].code.as_deref(), Some("budget_exhausted"));
    assert_eq!(calls[2].intent_at, None);
    assert!([0, 1, 3].iter().all(|n| calls[*n].outcome == Outcome::Ok));
}

#[test]
fn a_call_that_waited_for_its_provider_reserves_before_a_later_one() {
    let f = fixture(0.10, true);
    f.only_the_programs_steps_write();
    let mut args = input();
    args["max_cost_usd"] = json!(0.10);
    f.host.catalog_error.store(true, Ordering::SeqCst);
    f.issue(0, "llm_classify", args.clone());
    f.console_handshake("waiting for provider");
    f.host.catalog_error.store(false, Ordering::SeqCst);
    f.issue(1, "llm_classify", args);
    // The sleep ends only after call 1 was taken in, so call 0 becomes ready
    // second.
    f.sleep(2, "0");
    assert_eq!(f.delivery().position, 2);
    f.catalog_notice();
    f.blocked(&[0, 1]);
    let refused = f.delivery();
    assert_eq!(refused.position, 1);
    assert_eq!(
        parse(refused.value.as_str()).unwrap()["code"],
        "budget_exhausted"
    );
    assert_eq!(f.attempt().key, store::call_key("r", 0));
    assert!(f.attempts.try_recv().is_err());
}

#[test]
fn program_classify_charges_reported_cost_and_overrun() {
    let f = fixture(0.30, true);
    let mut args = input();
    args["max_cost_usd"] = json!(0.001);
    f.issue(0, "llm_classify", args);
    let attempt = f.attempt();
    assert_eq!(attempt.input["max_cost_usd"], 0.001);
    attempt
        .reply
        .send(Ok(
            json!({"model":"example/classifier","answers":{},"usage":{},"cost_usd":0.42}),
        ))
        .unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    assert_eq!(spent(&f), 0.42);
    f.finish("1");
    let result = f.terminal();
    assert_eq!(result["budgets"]["model_cost_usd"]["spent"], 0.42);
    assert!(
        (result["budgets"]["model_cost_usd"]["remaining"]
            .as_f64()
            .unwrap()
            + 0.12)
            .abs()
            < 1e-12
    );
    f.cleanup(false);
}

#[test]
fn program_classify_unmeasured_charges_max_and_refusals_are_free() {
    let f = fixture(0.30, true);
    for (pos, code) in [
        "invalid_params",
        "scope_required",
        "flow_scope_required",
        "cost_unpriceable",
        "cost_exceeded",
        "provider_not_allowed",
        "not_started",
        "cost_unmeasured",
    ]
    .into_iter()
    .enumerate()
    {
        let mut args = input();
        args["max_cost_usd"] = json!(0.10);
        f.issue(pos as u64, "llm_classify", args);
        f.attempt()
            .reply
            .send(Err(WireError::RefusedDetails {
                code: code.into(),
                message: code.into(),
                detail: json!({"consent":{}}),
            }))
            .unwrap();
        assert_eq!(f.delivery().settlement, Settlement::Rejected);
        assert_eq!(
            spent(&f),
            if code == "cost_unmeasured" { 0.10 } else { 0.0 }
        );
    }
    f.cleanup(true);
}

#[test]
fn untagged_program_classify_is_an_ordinary_call() {
    let f = fixture(0.0, false);
    f.issue(0, "llm_classify", input());
    let attempt = f.attempt();
    assert_eq!(attempt.input["max_cost_usd"], 0.01);
    attempt
        .reply
        .send(Ok(json!({"answers":{},"usage":{},"cost_usd":1})))
        .unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    assert_eq!(spent(&f), 0.0);
    f.cleanup(true);
}

#[test]
fn program_classify_cancelled_before_dispatch_releases_reservation() {
    let f = fixture(0.30, true);
    f.host
        .store
        .write(|tx| {
            store::insert_call(tx, "r", 0, "llm_classify", 1, CallStart::Queued)?;
            let mut args = input();
            crate::classify_cost::reserve(tx, "r", 0, 100, 0.30, &mut args)?.unwrap();
            assert_eq!(store::settle_pending_calls(tx, "r", 101)?, (1, 0));
            Ok(())
        })
        .unwrap();
    assert_eq!(spent(&f), 0.0);
    f.cleanup(true);
}

/// A provider refusal reaches the supervisor with its `detail`, which is where
/// the spend marker is. Charging must follow the marker, not only the code: the
/// reservation here is 0.10, so a free and a measured charge both differ from
/// it, and either would have charged the reservation before.
#[test]
fn program_classify_refusal_charges_by_the_spend_marker_in_its_detail() {
    let f = fixture(0.30, true);
    // The classify contract requires a ceiling; 0.10 is the reservation the
    // supervisor records for each call.
    let mut args = input();
    args["max_cost_usd"] = json!(0.10);
    f.issue(0, "llm_classify", args);
    let first = f.attempt();
    assert_eq!(first.input["max_cost_usd"], 0.10);
    first
        .reply
        .send(Err(WireError::RefusedDetails {
            code: "rate_limited".into(),
            message: "the provider rate-limited the call".into(),
            detail: json!({"class": "transient", "no_spend": true}),
        }))
        .unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Rejected);
    assert_eq!(spent(&f), 0.0);

    let mut args = input();
    args["max_cost_usd"] = json!(0.10);
    f.issue(1, "llm_classify", args);
    let second = f.attempt();
    assert_eq!(second.input["max_cost_usd"], 0.10);
    second
        .reply
        .send(Err(WireError::RefusedDetails {
            code: "provider_error".into(),
            message: "the provider failed after billing".into(),
            detail: json!({"class": "transient", "cost_usd": 0.003}),
        }))
        .unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Rejected);
    assert_eq!(spent(&f), 0.003);
    f.cleanup(true);
}

fn complete_fixture() -> Fixture {
    complete_fixture_until(100_000)
}

fn complete_fixture_until(deadline: i64) -> Fixture {
    let f = Fixture::new();
    let catalog = parse(include_str!(
        "../../../../test-vectors/llm-complete-v1/tool-result-v1/catalog.ok.json"
    ))
    .unwrap();
    let entry = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["name"] == "llm_complete")
        .unwrap();
    f.catalog.set_op(
        "broca",
        "llm_complete",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    f.catalog
        .set_tool_contract("broca", "llm_complete", entry.clone());
    assert_eq!(entry["result_format"], "tool-result/v1");
    f.host.content_results.store(true, Ordering::SeqCst);
    f.start(
        &[(
            "llm_complete",
            "broca",
            "llm_complete",
            entry["input_schema"].clone(),
        )],
        Limits {
            model_cost_usd: 0.25,
            ..Limits::default()
        },
        deadline,
    );
    assert!(matches!(
        f.parent.recv_timeout(TIMEOUT).unwrap(),
        ParentMessage::Activate(_)
    ));
    f
}

fn complete_input(ceiling: f64) -> Value {
    json!({"demand":{"iq":50},"prompt":"Name a color.","max_output_tokens":500,"max_cost_usd":ceiling})
}

#[test]
fn program_complete_caps_dispatch_and_charges_the_reported_cost() {
    let f = complete_fixture();
    f.issue(0, "llm_complete", complete_input(1.0));
    let attempt = f.attempt();
    assert_eq!(attempt.input["max_cost_usd"], 0.25);
    assert_eq!(spent(&f), 0.25, "before the provider settles");
    let reply = parse(include_str!(
        "../../../../test-vectors/llm-complete-v1/tool-result-v1/text-answer.ok.json"
    ))
    .unwrap();
    attempt.reply.send(Ok(reply)).unwrap();
    let delivery = f.delivery();
    assert_eq!(delivery.settlement, Settlement::Fulfilled);
    assert_eq!(parse(delivery.value.as_str()).unwrap()["text"], "Teal.");
    f.finish("null");
    assert_eq!(f.terminal()["budgets"]["model_cost_usd"]["spent"], 0.0105);
    f.cleanup(false);
}

/// The ledger is no second home for what a program tells a model, not even
/// while the call is under way.
#[test]
fn a_model_input_made_of_an_earlier_reply_is_sent_unchanged_and_never_stored() {
    let f = complete_fixture();
    let kept = || -> Vec<String> {
        f.host
            .store
            .read(|c| {
                Ok(
                    c.prepare("SELECT args FROM classify_costs ORDER BY position")?
                        .query_map([], |r| r.get(0))?
                        .collect::<rusqlite::Result<_>>()?,
                )
            })
            .unwrap()
    };
    let reply = parse(include_str!(
        "../../../../test-vectors/llm-complete-v1/tool-result-v1/text-answer.ok.json"
    ))
    .unwrap();
    f.issue(0, "llm_complete", complete_input(0.10));
    f.attempt().reply.send(Ok(reply.clone())).unwrap();
    let answer = parse(f.delivery().value.as_str()).unwrap();

    let mut second = complete_input(0.10);
    second["prompt"] = json!(format!("Why {}", answer["text"]));
    f.issue(1, "llm_complete", second.clone());
    let attempt = f.attempt();
    assert_eq!(attempt.input, second);
    assert_eq!(kept(), ["{}", "{}"], "before the provider settles");
    attempt.reply.send(Ok(reply)).unwrap();
    f.delivery();
    f.finish("null");
    f.terminal();
    assert_eq!(kept(), ["{}", "{}"]);
}

#[test]
fn a_second_reservation_at_one_position_is_refused_and_changes_nothing() {
    let f = Fixture::new();
    let reserve = |ceiling: f64| {
        let mut args = input();
        args["max_cost_usd"] = json!(ceiling);
        f.host
            .store
            .write(|tx| crate::classify_cost::reserve(tx, "r", 0, 100, 0.30, &mut args))
    };
    reserve(0.10).unwrap().unwrap();
    let error = reserve(0.20).unwrap_err();
    assert!(error.to_string().contains("already reserved"), "{error}");
    assert_eq!(spent(&f), 0.10);
}

/// A model call can wait for a person. If nobody answers and the provider says
/// it never ran, its money is there for the next call; if the provider can't
/// say, the money stays spent.
#[test]
fn a_model_call_nobody_answered_costs_nothing_only_if_it_never_ran() {
    for (answer, code, charged) in [
        (json!({"answer":"withdrawn"}), "person_not_answered", 0.0),
        (
            json!({"answer":"already_started","outcome":"unknown"}),
            "outcome_unknown",
            0.10,
        ),
    ] {
        let near = |value: &Value, expected: f64| {
            assert!(
                (value.as_f64().unwrap() - expected).abs() < 1e-9,
                "{code}: {value}"
            );
        };
        let f = complete_fixture_until(FAR_DEADLINE);
        f.host.custody_controlled.store(true, Ordering::SeqCst);
        f.issue(0, "llm_complete", complete_input(0.10));
        let held = f.attempt();
        let handled = f.block_handled();
        f.worker
            .send(WorkerMessage::Blocked { awaiting: vec![0] })
            .unwrap();
        handled.recv_timeout(TIMEOUT).unwrap();
        held.reply.send(Ok(held_reply())).unwrap();
        let pull = f.custody_attempt("late_results");
        f.clock.set(600_100);
        f.custody_attempt("tool.withdraw")
            .reply
            .send(Ok(answer))
            .unwrap();
        let error = parse(f.delivery().value.as_str()).unwrap();
        assert_eq!(error["code"], code);

        f.issue(1, "llm_complete", complete_input(1.0));
        let next = f.attempt();
        near(&next.input["max_cost_usd"], 0.25 - charged);
        next.reply
            .send(Ok(parse(include_str!(
                "../../../../test-vectors/llm-complete-v1/tool-result-v1/text-answer.ok.json"
            ))
            .unwrap()))
            .unwrap();
        assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
        drop(pull);
        f.finish("null");
        near(
            &f.terminal()["budgets"]["model_cost_usd"]["spent"],
            charged + 0.0105,
        );
    }
}

#[test]
fn program_complete_charges_refusals_by_the_spend_marker() {
    let f = complete_fixture();
    let no_spend = parse(include_str!(
        "../../../../test-vectors/llm-complete-v1/tool-result-v1/refused-cost-exceeded.refused.json"
    ))
    .unwrap();
    let unknown = parse(include_str!(
        "../../../../test-vectors/llm-complete-v1/tool-result-v1/refused-provider-error.refused.json"
    ))
    .unwrap();
    let mut malformed = no_spend.clone();
    malformed["detail"]["no_spend"] = json!("true");
    for (position, (reply, code, ceiling, cumulative_spend)) in [
        (no_spend, "cost_exceeded", 0.005, 0.0),
        (unknown, "provider_error", 0.0625, 0.0625),
        (
            json!({"code":"cost_unmeasured","message":"usage missing","detail":{"class":"permanent"}}),
            "cost_unmeasured",
            0.0625,
            0.125,
        ),
        (malformed, "cost_exceeded", 0.0625, 0.1875),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(reply["code"], code);
        f.issue(position as u64, "llm_complete", complete_input(ceiling));
        let attempt = f.attempt();
        assert_eq!(attempt.input["max_cost_usd"], ceiling);
        attempt
            .reply
            .send(Err(WireError::RefusedDetails {
                code: code.into(),
                message: reply["message"].as_str().unwrap().into(),
                detail: reply["detail"].clone(),
            }))
            .unwrap();
        let delivery = f.delivery();
        assert_eq!(delivery.settlement, Settlement::Rejected);
        assert_eq!(parse(delivery.value.as_str()).unwrap()["code"], code);
        assert_eq!(spent(&f), cumulative_spend, "{code}");
    }
    f.cleanup(true);
}

/// Stops the fixture's Basal and opens its store again, as the next start does.
fn reopened(mut f: Fixture) -> Fixture {
    f.supervisor.shutdown().unwrap();
    let dir = f.dir.clone();
    // Dropping a fixture deletes its directory, and this one is still needed.
    f.dir = dir.join("nothing");
    drop(f);
    let until = Instant::now() + TIMEOUT;
    // A tool thread that is just ending may hold the old store a moment longer.
    while Store::open(dir.join("core.db"), Durability::throwaway()).is_err() {
        assert!(Instant::now() < until, "the old store was not let go");
        thread::yield_now();
    }
    Fixture::at(dir)
}

/// A program can be cancelled while a provider holds its model call. What the
/// provider then says of the call decides what it cost, and it is stored.
#[test]
fn a_cancelled_program_pays_for_its_held_model_call_what_the_provider_can_prove() {
    for (answer, outcome, charged) in [
        (json!({"answer":"withdrawn"}), Outcome::Withdrawn, 0.0),
        (
            json!({"answer":"completed","result_retained":true,"result":{
                "content":[{"type":"text","text":"yes"}],
                "structuredContent":{"answers":{},"cost_usd":0.01}}}),
            Outcome::Ok,
            0.01,
        ),
        (
            json!({"answer":"already_started","outcome":"unknown"}),
            Outcome::OutcomeUnknown,
            0.10,
        ),
    ] {
        let f = Fixture::new();
        f.catalog.set_tool_contract(
            "notes",
            "read",
            json!({"capabilities":[cortexkit_llm_tools::classify::TAG]}),
        );
        f.host.content_results.store(true, Ordering::SeqCst);
        f.host.custody_controlled.store(true, Ordering::SeqCst);
        f.start(
            &[(
                "llm_classify",
                "notes",
                "read",
                cortexkit_llm_tools::classify::input_schema(),
            )],
            Limits {
                model_cost_usd: 0.30,
                ..Limits::default()
            },
            FAR_DEADLINE,
        );
        f.parent.recv_timeout(TIMEOUT).unwrap();
        let mut args = input();
        args["max_cost_usd"] = json!(0.10);
        f.issue(0, "llm_classify", args);
        f.attempt().reply.send(Ok(held_reply())).unwrap();
        let pull = f.custody_attempt("late_results");
        assert_eq!(spent(&f), 0.10, "before the provider settles");

        let supervisor = f.supervisor.clone();
        let cancel = spawn_bounded(move || supervisor.cancel("r").unwrap().unwrap());
        f.custody_attempt("tool.withdraw")
            .reply
            .send(Ok(answer))
            .unwrap();
        let result = cancel.join("cancel of the run holding a model call");
        assert_eq!(result["status"], "cancelled");
        assert_eq!(result["budgets"]["model_cost_usd"]["spent"], charged);
        drop(pull);

        let f = reopened(f);
        let result = f.supervisor.result("r").unwrap().unwrap();
        assert_eq!(result["calls"][0]["outcome"], outcome.as_str());
        assert_eq!(result["budgets"]["model_cost_usd"]["spent"], charged);
    }
}

const EXTRACT_SUCCESS: &str =
    include_str!("../../../../test-vectors/llm-extract-v1/extract-success.ok.json");
const EXTRACT_REPLAY: &str =
    include_str!("../../../../test-vectors/llm-extract-v1/extract-replay.ok.json");
const EXTRACT_PAID: &str =
    include_str!("../../../../test-vectors/llm-extract-v1/extract-paid.refused.json");
const EXTRACT_CEILING: &str =
    include_str!("../../../../test-vectors/llm-extract-v1/extract-ceiling.refused.json");
const EXTRACT_COST: f64 = 1.1e-6;

#[test]
fn program_extract_reply_vectors_are_pinned() {
    use sha2::{Digest, Sha256};

    let sums = include_str!("../../../../test-vectors/llm-extract-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "f9a2b51da723ee7f9ad1d115ef44f83d1c92dfc6c11cd515c0320707b6c3b390"
    );
    let files = [
        ("extract-ceiling.refused.json", EXTRACT_CEILING),
        ("extract-paid.refused.json", EXTRACT_PAID),
        ("extract-replay.ok.json", EXTRACT_REPLAY),
        ("extract-success.ok.json", EXTRACT_SUCCESS),
        (
            "README.md",
            include_str!("../../../../test-vectors/llm-extract-v1/README.md"),
        ),
    ];
    let actual: String = files
        .into_iter()
        .map(|(name, body)| format!("{:x}  {name}\n", Sha256::digest(body)))
        .collect();
    assert_eq!(sums, actual);
}

fn extract_fixture() -> Fixture {
    let f = Fixture::new();
    f.catalog.set_op(
        "broca",
        "llm_extract",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    f.catalog.set_tool_contract(
        "broca",
        "llm_extract",
        json!({"capabilities":[extract::TAG],"result_format":"tool-result/v1"}),
    );
    f.host.content_results.store(true, Ordering::SeqCst);
    f.start(
        &[(
            "llm_extract",
            "broca",
            "llm_extract",
            extract::input_schema(),
        )],
        Limits {
            model_cost_usd: 0.25,
            ..Limits::default()
        },
        100_000,
    );
    assert!(matches!(
        f.parent.recv_timeout(TIMEOUT).unwrap(),
        ParentMessage::Activate(_)
    ));
    f
}

fn extract_input(ceiling: f64) -> Value {
    let request: extract::Request = serde_json::from_value(json!({
        "model":"example/extractor",
        "fields":{"total":{"type":"number","instructions":"Extract the total."}},
        "item":{"state":"The total is 123."},
        "max_cost_usd":ceiling
    }))
    .unwrap();
    extract::validate_request(&request).unwrap();
    serde_json::to_value(request).unwrap()
}

#[test]
fn program_extract_caps_dispatch_and_charges_the_reported_cost() {
    let f = extract_fixture();
    assert_eq!(EXTRACT_REPLAY, EXTRACT_SUCCESS);
    let expected = parse(EXTRACT_SUCCESS).unwrap()["structuredContent"].clone();
    let mut prior_key = None;
    // The reply body cannot distinguish a replay from a fresh result. Use a
    // new call key for the second charge; a same-key retry uses one position.
    for (position, (body, ceiling, cumulative_spend)) in [
        (EXTRACT_SUCCESS, 0.25, EXTRACT_COST),
        (EXTRACT_REPLAY, 0.25 - EXTRACT_COST, 2.0 * EXTRACT_COST),
    ]
    .into_iter()
    .enumerate()
    {
        f.issue(position as u64, "llm_extract", extract_input(1.0));
        let attempt = f.attempt();
        assert_ne!(prior_key.as_ref(), Some(&attempt.key));
        prior_key = Some(attempt.key);
        assert_eq!(attempt.input["max_cost_usd"], ceiling);
        assert_eq!(spent(&f), 0.25, "before the provider settles");
        attempt.reply.send(Ok(parse(body).unwrap())).unwrap();
        let delivery = f.delivery();
        assert_eq!(delivery.settlement, Settlement::Fulfilled);
        assert_eq!(parse(delivery.value.as_str()).unwrap(), expected);
        assert_eq!(spent(&f), cumulative_spend);
    }
    f.finish("null");
    assert_eq!(
        f.terminal()["budgets"]["model_cost_usd"]["spent"],
        2.0 * EXTRACT_COST
    );
    f.cleanup(false);
}

#[test]
fn program_extract_charges_refusals_by_the_spend_marker() {
    let f = extract_fixture();
    let refusal = errors::refusal("provider_error", "extraction provider failed").unwrap();
    let marked_refusal =
        |detail| json!({"code":refusal.code,"message":refusal.message,"detail":detail});
    let mut prior_spend = 0.0;
    for (position, (reply, code, settled_spend)) in [
        (parse(EXTRACT_CEILING).unwrap(), "cost_exceeded", 0.0),
        // Unlike cost_exceeded, provider_error is not free without a marker.
        (
            marked_refusal(refusal.detail.clone().with_no_spend()),
            "provider_error",
            0.0,
        ),
        (
            parse(EXTRACT_PAID).unwrap(),
            "answer_too_large",
            EXTRACT_COST,
        ),
        (
            marked_refusal(refusal.detail.clone().with_cost_unknown()),
            "provider_error",
            EXTRACT_COST + 0.0625,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        f.issue(position as u64, "llm_extract", extract_input(0.0625));
        let attempt = f.attempt();
        assert_eq!(spent(&f), prior_spend + 0.0625);
        assert_eq!(reply["code"], code);
        attempt
            .reply
            .send(Err(WireError::RefusedDetails {
                code: code.into(),
                message: reply["message"].as_str().unwrap().into(),
                detail: reply["detail"].clone(),
            }))
            .unwrap();
        let delivery = f.delivery();
        assert_eq!(delivery.settlement, Settlement::Rejected);
        let value = parse(delivery.value.as_str()).unwrap();
        assert_eq!(value["code"], code);
        assert_eq!(value["detail"], reply["detail"]);
        assert_eq!(spent(&f), settled_spend, "{code}");
        prior_spend = settled_spend;
    }
    f.cleanup(true);
}
