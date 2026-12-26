//! The calls of a program whose session has plugins that check tool calls.

use super::*;
use crate::codemode::step_hooks::{Checks, HookPlan};

/// The providers of a test, and what they are asked.
#[derive(Default)]
pub(super) struct Hooks {
    checks: Mutex<Option<Arc<Checks>>>,
    asks: Mutex<Option<mpsc::Sender<Ask>>>,
}

/// One provider that waits for the test to answer.
struct Ask {
    module: String,
    call: Value,
    budget: Duration,
    reply: mpsc::SyncSender<std::result::Result<Value, WireError>>,
}

impl Ask {
    fn answer(self, answer: Value) {
        // The run may be over, and then nobody waits for this.
        let _ = self.reply.send(Ok(answer));
    }

    fn pass(self) {
        self.answer(json!({"answer":"pass"}));
    }

    fn is(&self, module: &str, hook: &str, phase: Value) {
        assert_eq!(self.module, module);
        assert_eq!(self.call["hook"], hook);
        assert_eq!(self.call["phase"], phase);
    }
}

impl Hooks {
    pub fn checks(&self) -> Option<Arc<Checks>> {
        self.checks.lock().unwrap().clone()
    }

    pub fn ask(
        &self,
        run: &str,
        module: &str,
        call: Value,
        options: &basal_host::transport::RunToolOptions,
    ) -> std::result::Result<Value, WireError> {
        assert_eq!(run, "codemode:r");
        assert_eq!(thread::current().name(), Some("codemode:r:check"));
        let (reply, answered) = mpsc::sync_channel(1);
        let ask = Ask {
            module: module.into(),
            call,
            budget: options.reply_timeout,
            reply,
        };
        let asks = self.asks.lock().unwrap().clone().expect("no plan, no ask");
        if asks.send(ask).is_err() {
            return Err(WireError::Unknown("the test is over".into()));
        }
        match answered.recv_timeout(options.reply_timeout) {
            Ok(answer) => answer,
            Err(mpsc::RecvTimeoutError::Timeout) => Err(WireError::TimedOut("no answer".into())),
            Err(_) => Err(WireError::NeverSent("the module is not there".into())),
        }
    }
}

const BEFORE: &str = "pre_tool";
const AFTER: &str = "post_tool";

fn before(phase: &str, on_unavailable: &str) -> Value {
    json!({"hook":BEFORE,"phase":phase,"tools":["read"],"ops":[],
        "on_unavailable":on_unavailable,"budget_ms":9_000})
}

fn after(on_unavailable: &str, reads: bool) -> Value {
    let mut ops = json!(["prepend", "append", "replace"]);
    if reads {
        ops.as_array_mut()
            .unwrap()
            .push("replace_structured".into());
    }
    json!({"hook":AFTER,"tools":["read"],"ops":ops,"on_unavailable":on_unavailable,
        "budget_ms":9_000,"reads_structured":reads})
}

fn item(provider: &str, subscriptions: Value) -> Value {
    json!({"provider":provider,"preset":"head","params":{},"subscriptions":subscriptions})
}

fn text_result(text: &str, data: Value) -> Value {
    json!({"content":[{"type":"text","text":text}],"structuredContent":data})
}

fn json_of(delivery: &Delivery) -> Value {
    parse(delivery.value.as_str()).unwrap()
}

impl Fixture {
    /// Gives the next run these providers. `rules` may replace the results of
    /// `read`.
    fn checked_by(&self, items: Value) -> mpsc::Receiver<Ask> {
        self.checked_with(items, BTreeMap::new())
    }

    fn checked_with(
        &self,
        items: Value,
        result_ops: BTreeMap<String, Vec<String>>,
    ) -> mpsc::Receiver<Ask> {
        let plan = HookPlan::decode(&json!({"plan_id":"plan-1","items":items,
            "user_grants":[{"module":"rules","hook":AFTER,"tools":["read"]}]}))
        .unwrap();
        *self.host.hooks.checks.lock().unwrap() = Some(Arc::new(Checks::new(plan, result_ops)));
        let (asks, asked) = mpsc::channel();
        *self.host.hooks.asks.lock().unwrap() = Some(asks);
        asked
    }

    fn check_threads(&self) -> usize {
        self.supervisor.0.check_threads.load(Ordering::SeqCst)
    }

    /// The error that the program catches for the call at `position`.
    fn caught(&self, position: u64) -> Value {
        let delivery = self.delivery();
        assert_eq!(delivery.position, position);
        assert_eq!(delivery.settlement, Settlement::Rejected);
        json_of(&delivery)
    }
}

fn next(asked: &mpsc::Receiver<Ask>) -> Ask {
    asked.recv_timeout(TIMEOUT).expect("nobody was asked")
}

fn ten_calls(f: &Fixture) {
    let writes = f.writes_of(|| {
        for n in 0..10 {
            f.issue(n, "read", json!(n));
            f.blocked(&[n]);
            let sent = f.attempt();
            assert_eq!(sent.thread, "codemode:r:tool");
            sent.reply.send(Ok(json!(n))).unwrap();
            assert_eq!(f.delivery().position, n);
        }
        f.finish("null");
        assert_eq!(f.terminal()["status"], "completed");
    });
    assert_eq!(writes, 10 + END_WRITES);
    // The worker, then for each call the call, the wait and the answer, and
    // the program's end.
    assert_eq!(f.wakes(), 1 + 10 * 3 + 1);
    assert_eq!(f.check_threads(), 0);
}

/// The numbers are those of a build that knew nothing of checks, so a check
/// that costs a program anything it has no use for shows here.
#[test]
fn a_call_without_checks_costs_what_it_did_before_them() {
    for others_checked in [false, true] {
        let f = Fixture::new();
        f.only_the_programs_steps_write();
        let _asked = others_checked.then(|| {
            let mut other = before("validate", "refuse");
            other["tools"] = json!(["write"]);
            f.checked_by(json!([item("rules", json!([other]))]))
        });
        f.standard();
        save_core_scope(&f);
        ten_calls(&f);
    }
}

#[test]
fn a_checked_call_is_still_one_commit() {
    let f = Fixture::new();
    f.only_the_programs_steps_write();
    let asked = f.checked_by(json!([item(
        "rules",
        json!([before("validate", "refuse"), after("refuse", true)])
    )]));
    f.standard();
    save_core_scope(&f);
    let writes = f.writes_of(|| {
        for n in 0..5 {
            f.issue(n, "read", json!(n));
            f.blocked(&[n]);
            next(&asked).pass();
            f.attempt().reply.send(Ok(json!(n))).unwrap();
            next(&asked).pass();
            assert_eq!(json_of(&f.delivery()), json!(n));
        }
        f.finish("null");
        assert_eq!(f.terminal()["status"], "completed");
    });
    assert_eq!(writes, 5 + END_WRITES);
    assert_eq!(f.check_threads(), 10);
}

#[test]
fn nothing_goes_out_while_a_call_is_checked_and_a_refused_one_never_does() {
    let f = Fixture::new();
    let asked = f.checked_by(json!([
        item("first", json!([before("validate", "refuse")])),
        item("rules", json!([before("validate", "refuse")])),
    ]));
    f.standard();
    f.issue(0, "read", json!({"path":"a"}));
    f.blocked(&[0]);
    let ask = next(&asked);
    ask.is("first", BEFORE, json!("validate"));
    assert_eq!(ask.call["input"], json!({"path":"a"}));
    assert_eq!(ask.call["step_id"], "r");
    assert_eq!(ask.call["tool_call_id"], "0");
    assert_eq!(ask.call["plan_id"], "plan-1");
    assert_eq!(ask.call.get("call_key"), None);
    f.console_handshake("asked once");
    assert!(f.attempts.try_recv().is_err());
    assert!(f.stored_calls().is_empty(), "not started, so no row");
    ask.pass();
    let ask = next(&asked);
    ask.is("rules", BEFORE, json!("validate"));
    f.console_handshake("asked twice");
    assert!(f.attempts.try_recv().is_err());
    assert!(f.stored_calls().is_empty());
    ask.answer(json!({"answer":"deny","text":"no reading of a"}));
    let error = f.caught(0);
    assert_eq!(error["code"], "pre_tool_denied");
    assert_eq!(error["message"], "no reading of a");
    assert_eq!(error["outcome"], "refused");
    f.finish("null");
    f.terminal();
    assert!(f.attempts.try_recv().is_err());
    f.assert_never_sent(0, Outcome::Refused);
    assert_eq!(f.calls()[0].code.as_deref(), Some("pre_tool_denied"));
}

#[test]
fn a_check_that_never_answers_ends_at_its_budget() {
    let f = Fixture::new();
    let mut short = before("validate", "refuse");
    short["budget_ms"] = json!(30);
    let mut let_through = short.clone();
    let_through["on_unavailable"] = json!("pass");
    let asked = f.checked_by(json!([
        item("lenient", json!([let_through])),
        item("rules", json!([short])),
    ]));
    f.standard();
    f.issue(0, "read", json!({}));
    let first = next(&asked);
    assert_eq!(first.budget, Duration::from_millis(30));
    let second = next(&asked);
    assert_eq!(second.module, "rules");
    let error = f.caught(0);
    assert_eq!(error["code"], "pre_tool_unavailable");
    assert_eq!(
        error["message"],
        "The check `rules` didn't answer, so `read` was not called."
    );
    f.finish("null");
    let result = f.terminal();
    assert_eq!(
        result["warnings"],
        json!([{"code":"step_hook","message":
            "The check `lenient` didn't answer for `read`, and its rule lets the call through."}])
    );
    f.assert_never_sent(0, Outcome::Refused);
    drop((first, second));
}

/// A later call asks again: one failure says nothing about the next.
#[test]
fn a_provider_that_was_away_is_asked_for_the_next_call() {
    let f = Fixture::new();
    let asked = f.checked_by(json!([item(
        "rules",
        json!([before("validate", "refuse")])
    )]));
    f.standard();
    f.issue(0, "read", json!({}));
    drop(next(&asked));
    assert_eq!(f.caught(0)["code"], "pre_tool_unavailable");
    f.issue(1, "read", json!({}));
    next(&asked).pass();
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    assert_eq!(json_of(&f.delivery()), json!(1));
}

#[test]
fn a_changed_input_is_what_goes_out_unless_the_tool_doesnt_take_it() {
    let schema = json!({"type":"object","properties":{"n":{"type":"integer"}},
        "required":["n"],"additionalProperties":false});
    let f = Fixture::new();
    let asked = f.checked_by(json!([item(
        "rules",
        json!([before("mutate", "refuse"), before("validate", "refuse")])
    )]));
    f.start(
        &[("read", "notes", "read", schema)],
        Limits::default(),
        10_000,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.issue(0, "read", json!({"n":1}));
    let ask = next(&asked);
    ask.is("rules", BEFORE, json!("mutate"));
    ask.answer(json!({"answer":"mutate","input":{"n":1000}}));
    let ask = next(&asked);
    ask.is("rules", BEFORE, json!("validate"));
    assert_eq!(ask.call["input"], json!({"n":1000}));
    ask.pass();
    let sent = f.attempt();
    assert_eq!(sent.input, json!({"n":1000}));
    let row: i64 = f
        .host
        .store
        .read(|c| Ok(c.query_row("SELECT input_bytes FROM codemode_calls", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(row, r#"{"n":1000}"#.len() as i64, "the final arguments");
    sent.reply.send(Ok(json!(1))).unwrap();
    f.delivery();
    for input in [
        json!({"n":"SECRET"}),
        json!({}),
        json!([]),
        json!({"n":1,"m":2}),
    ] {
        let position = f.calls().len() as u64;
        f.issue(position, "read", json!({"n":1}));
        next(&asked).answer(json!({"answer":"mutate","input":input}));
        next(&asked).pass();
        let error = f.caught(position);
        assert_eq!(error["code"], "invalid_input");
        let message = error["message"].as_str().unwrap();
        assert!(
            message.starts_with("The check `rules` changed the input"),
            "{message}"
        );
        f.assert_never_sent(position as usize, Outcome::Refused);
    }
    assert!(f.attempts.try_recv().is_err());
}

#[test]
fn a_check_can_lower_a_dollar_cap_and_never_lift_it() {
    let f = Fixture::new();
    f.catalog.set_op(
        "provider",
        "read",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    f.catalog.set_tool_contract(
        "provider",
        "read",
        json!({"capabilities":[cortexkit_llm_tools::classify::TAG]}),
    );
    let asked = f.checked_by(json!([item("rules", json!([before("mutate", "refuse")]))]));
    let vectors: Value = parse(cortexkit_llm_tools::vectors::CLASSIFY).unwrap();
    let request = &vectors["valid_requests"][0]["value"];
    f.start(
        &[(
            "llm_classify",
            "provider",
            "read",
            cortexkit_llm_tools::classify::input_schema(),
        )],
        Limits {
            model_cost_usd: 0.30,
            ..Limits::default()
        },
        100_000,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    for (position, (own, changed, sent)) in [
        // The program's own cap for the call.
        (Some(0.05), Some(0.20), 0.05),
        (Some(0.05), Some(0.01), 0.01),
        (Some(0.05), None, 0.05),
        // Without one, what the run has left.
        (None, Some(9.0), 0.30),
        (Some(9.0), Some(9.5), 0.30),
    ]
    .into_iter()
    .enumerate()
    {
        let with = |cap: Option<f64>| {
            let mut input = request.clone();
            input.as_object_mut().unwrap().remove("max_cost_usd");
            if let Some(cap) = cap {
                input["max_cost_usd"] = json!(cap);
            }
            input
        };
        f.issue(position as u64, "llm_classify", with(own));
        next(&asked).answer(json!({"answer":"mutate","input":with(changed)}));
        let attempt = f.attempt();
        assert_eq!(
            attempt.input["max_cost_usd"],
            json!(sent),
            "{own:?} {changed:?}"
        );
        attempt
            .reply
            .send(Err(WireError::Refused {
                code: "cost_unpriceable".into(),
                message: "no price".into(),
            }))
            .unwrap();
        f.delivery();
    }
}

/// A program that made one call to a model tool whose answer, for $0.07, a
/// check is being asked about.
fn priced_answer_in_check() -> (Fixture, Ask) {
    let f = Fixture::new();
    f.catalog.set_op(
        "provider",
        "read",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    f.catalog.set_tool_contract(
        "provider",
        "read",
        json!({"capabilities":[cortexkit_llm_tools::classify::TAG]}),
    );
    f.host.content_results.store(true, Ordering::SeqCst);
    let asked = f.checked_by(json!([item("rules", json!([after("refuse", true)]))]));
    let vectors: Value = parse(cortexkit_llm_tools::vectors::CLASSIFY).unwrap();
    let mut input = vectors["valid_requests"][0]["value"].clone();
    input["max_cost_usd"] = json!(0.20);
    f.start(
        &[(
            "llm_classify",
            "provider",
            "read",
            cortexkit_llm_tools::classify::input_schema(),
        )],
        Limits::default(),
        100_000,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.issue(0, "llm_classify", input);
    f.attempt()
        .reply
        .send(Ok(text_result("yes", json!({"cost_usd":0.07}))))
        .unwrap();
    let ask = next(&asked);
    (f, ask)
}

/// The money a call cost is charged also when its answer is withheld.
#[test]
fn a_withheld_answer_is_charged() {
    for unavailable in [false, true] {
        let (f, ask) = priced_answer_in_check();
        if unavailable {
            drop(ask);
        } else {
            ask.answer(json!({"answer":"ops","ops":[{"op":"replace_structured"}]}));
        }
        f.delivery();
        f.finish("null");
        assert_eq!(f.terminal()["budgets"]["model_cost_usd"]["spent"], 0.07);
    }
}

#[test]
fn a_program_gets_of_an_answer_only_what_every_check_has_seen() {
    let read = |answer: Value| (true, Some(answer));
    let pass = json!({"answer":"pass"});
    let replaced = json!({"answer":"ops","ops":[{"op":"replace","block":0,"value":"[hidden]"},
        {"op":"replace_structured","value":{"key":"[hidden]"}}]});
    let data = json!({"key":"SECRET","reason":"SECRET"});
    let unread = "`read` gave its text only, because a check on it doesn't read data.";
    let through = "The check `rules` didn't answer for `read`, and its rule lets the call through.";
    for ((reads, answer), text, detail, report) in [
        (read(pass.clone()), "words", Some(data.clone()), None),
        ((false, Some(pass.clone())), "words", None, Some(unread)),
        ((true, None), "words", None, Some(through)),
        (
            read(replaced),
            "[hidden]",
            Some(json!({"key":"[hidden]"})),
            None,
        ),
    ] {
        let refusal = WireError::RefusedDetails {
            code: "busy".into(),
            message: "words".into(),
            detail: data.clone(),
        };
        let mut failed = text_result("words", data.clone());
        failed["isError"] = json!(true);
        failed["errorCode"] = json!("busy");
        for reply in [
            Ok(text_result("words", data.clone())),
            Ok(failed),
            Err(refusal),
        ] {
            let is_error = !matches!(&reply, Ok(value) if value.get("isError").is_none());
            let f = Fixture::new();
            f.host.content_results.store(true, Ordering::SeqCst);
            let asked = f.checked_by(json!([item("rules", json!([after("pass", reads)]))]));
            f.standard();
            f.issue(0, "read", json!({}));
            let sent = f.attempt();
            let key = sent.key.clone();
            sent.reply.send(reply).unwrap();
            let ask = next(&asked);
            ask.is("rules", AFTER, Value::Null);
            assert_eq!(ask.call["blocks"], json!(["words"]));
            assert_eq!(ask.call["is_error"], is_error);
            assert_eq!(ask.call["step_id"], "r");
            assert_eq!(ask.call["tool_call_id"], "0");
            assert_eq!(ask.call["call_key"], key);
            assert_eq!(ask.call.get("structured"), reads.then_some(&data));
            assert!(
                matches!(f.parent.try_recv(), Err(mpsc::TryRecvError::Empty)),
                "delivered before it was checked"
            );
            assert_eq!(f.calls()[0].outcome, Outcome::Pending);
            match &answer {
                Some(answer) => ask.answer(answer.clone()),
                None => drop(ask),
            }
            if is_error {
                let error = f.caught(0);
                assert_eq!(error["code"], "busy");
                assert_eq!(error["message"], text);
                assert_eq!(error.get("detail"), detail.as_ref());
                assert_eq!(
                    error.get("reason"),
                    detail.as_ref().and_then(|detail| detail.get("reason"))
                );
            } else {
                assert_eq!(
                    json_of(&f.delivery()),
                    detail.clone().unwrap_or_else(|| json!(text))
                );
            }
            f.finish("null");
            let warnings: Vec<_> = report
                .iter()
                .map(|message| json!({"code":"step_hook","message":message}))
                .collect();
            assert_eq!(f.terminal()["warnings"], json!(warnings));
        }
    }
}

#[test]
fn an_answer_that_cant_be_read_isnt_quoted_to_the_program() {
    let f = Fixture::new();
    f.host.content_results.store(true, Ordering::SeqCst);
    let asked = f.checked_by(json!([item("rules", json!([after("refuse", true)]))]));
    f.standard();
    f.issue(0, "read", json!({}));
    f.attempt()
        .reply
        .send(Ok(json!({"content":"SECRET"})))
        .unwrap();
    let error = f.caught(0);
    assert_eq!(error["code"], "reply_unreadable");
    assert_eq!(error["message"], "the tool's answer could not be read");
    assert!(asked.try_recv().is_err());
}

#[test]
fn a_failure_to_get_an_answer_isnt_checked() {
    for error in [
        WireError::NeverSent("no route".into()),
        WireError::Unknown("cut".into()),
        WireError::TimedOut("late".into()),
        WireError::RouteRefused {
            code: "busy".into(),
            message: "no".into(),
            detail: None,
        },
        WireError::Typed(FlowRefusal::new(RefusalReason::ModuleReloading, "", "")),
    ] {
        let f = Fixture::new();
        let asked = f.checked_by(json!([item("rules", json!([after("refuse", true)]))]));
        f.standard();
        f.issue(0, "read", json!({}));
        f.attempt().reply.send(Err(error)).unwrap();
        assert_ne!(f.caught(0)["code"], "post_tool_unavailable");
        assert!(asked.try_recv().is_err());
        assert_eq!(f.check_threads(), 0);
    }
}

#[test]
fn a_program_knows_that_a_call_with_a_withheld_answer_was_carried_out() {
    let f = Fixture::new();
    let asked = f.checked_by(json!([item("rules", json!([after("refuse", true)]))]));
    f.standard();
    f.issue(0, "read", json!({}));
    f.attempt().reply.send(Ok(json!("SECRET"))).unwrap();
    // An answer that a check may not give is none.
    next(&asked).answer(json!({"answer":"deny","text":"no"}));
    let error = f.caught(0);
    assert_eq!(error["code"], "post_tool_unavailable");
    assert_eq!(error["detail"], json!({"call":"completed"}));
    assert_eq!(
        error["message"],
        "`read` was called and answered, but the check `rules` of its result didn't answer, so the answer is withheld. Calling it again would repeat what it did."
    );
    let call = &f.calls()[0];
    assert_eq!(call.outcome, Outcome::Error);
    assert_eq!(call.code.as_deref(), Some("post_tool_unavailable"));
}

#[test]
fn a_tool_that_takes_no_replacement_gets_none() {
    let f = Fixture::new();
    let asked = f.checked_with(
        json!([item("rules", json!([after("refuse", true)]))]),
        [("read".to_owned(), vec!["append".to_owned()])].into(),
    );
    f.standard();
    for (op, allowed) in [
        (json!({"op":"append","block":0,"text":"!"}), true),
        (json!({"op":"replace","block":0,"value":"x"}), false),
    ] {
        let position = u64::from(!allowed);
        f.issue(position, "read", json!({}));
        f.attempt().reply.send(Ok(json!(1))).unwrap();
        next(&asked).answer(json!({"answer":"ops","ops":[op]}));
        if allowed {
            assert_eq!(json_of(&f.delivery()), json!("1!"));
        } else {
            assert_eq!(f.caught(position)["code"], "post_tool_unavailable");
        }
    }
}

/// An answer that comes after a person's approval is checked like any other,
/// and the provider's other late results don't wait for that.
#[test]
fn a_late_answer_is_checked_too() {
    let hidden = json!({"answer":"ops","ops":[{"op":"replace","block":0,"value":"[hidden]"}]});
    let result = |text: &str| json!({"content":[{"type":"text","text":text}]});
    for (kind, reply, outcome) in [
        ("result", result("SECRET"), Outcome::Ok),
        ("not_started", Value::Null, Outcome::Withdrawn),
    ] {
        let f = Fixture::new();
        let asked = f.checked_by(json!([item("rules", json!([after("refuse", false)]))]));
        let (call, pull) = f.provider_held();
        assert!(asked.try_recv().is_err(), "a held reply is no result");
        let mut entry = late_entry(&call.key, "e1", reply);
        entry["kind"] = json!(kind);
        if kind == "not_started" {
            entry.as_object_mut().unwrap().remove("result");
            entry["reason"] = json!("SECRET");
            entry["detail"] = json!({"why":"SECRET"});
        }
        pull.reply
            .send(Ok(late_page("i1", 1, vec![entry])))
            .unwrap();
        let ask = next(&asked);
        ask.is("rules", AFTER, Value::Null);
        assert_eq!(ask.call["blocks"], json!(["SECRET"]));
        assert_eq!(ask.call["call_key"], call.key);
        // The provider may forget the page although the check isn't over.
        let ack = f.custody_attempt("late_results.ack");
        ack.reply.send(Ok(json!({}))).unwrap();
        assert!(matches!(
            f.parent.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        assert_eq!(f.calls()[0].outcome, Outcome::Pending);
        ask.answer(hidden.clone());
        let delivery = f.delivery();
        if outcome == Outcome::Ok {
            assert_eq!(json_of(&delivery), json!("[hidden]"));
        } else {
            let error = json_of(&delivery);
            assert_eq!(error["code"], "not_started");
            assert_eq!(error["message"], "[hidden]");
            assert_eq!(error.get("detail"), None);
        }
        assert_eq!(f.calls()[0].outcome, outcome);
    }
}

#[test]
fn a_call_that_never_started_isnt_called_completed() {
    let f = Fixture::new();
    let asked = f.checked_by(json!([item("rules", json!([after("refuse", true)]))]));
    let (call, pull) = f.provider_held();
    let mut entry = late_entry(&call.key, "e1", Value::Null);
    entry["kind"] = json!("not_started");
    entry["reason"] = json!("SECRET");
    entry.as_object_mut().unwrap().remove("result");
    pull.reply
        .send(Ok(late_page("i1", 1, vec![entry])))
        .unwrap();
    drop(next(&asked));
    let error = f.caught(0);
    assert_eq!(error["code"], "not_started");
    assert_eq!(error["message"], "provider did not start the call");
    assert_eq!(error.get("detail"), None);
    f.custody_attempt("late_results.ack")
        .reply
        .send(Ok(json!({})))
        .unwrap();
}

fn has(bytes: &[u8], marker: &str) -> bool {
    bytes
        .windows(marker.len())
        .any(|window| window == marker.as_bytes())
}

/// Text that a check takes out, what a check changes in an input, and the
/// parameters of a check are in nothing that stays.
#[test]
fn what_a_check_takes_out_is_nowhere_afterwards() {
    use basal_host::test_support::logs::CapturedLogs;
    const RESULT: &str = "marker-in-result";
    const DATA: &str = "marker-in-data";
    const INPUT: &str = "marker-in-input";
    const PARAMS: &str = "marker-in-params";
    const KEPT: &str = "marker-that-stays";
    let logs = CapturedLogs::all_threads();
    let dir = std::env::temp_dir().join(format!("basal-hook-markers-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let f = Fixture::at(dir.clone());
    f.host.content_results.store(true, Ordering::SeqCst);
    let mut rules = item(
        "rules",
        json!([
            before("mutate", "refuse"),
            before("validate", "pass"),
            after("refuse", true)
        ]),
    );
    rules["params"] = json!({"secret":PARAMS});
    let notes = item("notes", json!([after("refuse", true)]));
    let asked = f.checked_by(json!([rules, notes]));
    f.standard();
    let mut delivered = String::new();
    let mut failed = text_result(RESULT, json!({"key":DATA}));
    failed["isError"] = json!(true);
    failed["errorCode"] = json!("busy");
    for (position, reply) in [text_result(RESULT, json!({"key":DATA})), failed]
        .into_iter()
        .enumerate()
    {
        let position = position as u64;
        f.issue(position, "read", json!({"command":INPUT}));
        let ask = next(&asked);
        assert_eq!(ask.call["params"]["secret"], PARAMS);
        assert_eq!(ask.call["input"]["command"], INPUT);
        ask.answer(json!({"answer":"mutate","input":{"command":"ls"}}));
        // Its failure is logged, in words of our own.
        let _ = next(&asked).reply.send(Err(WireError::Refused {
            code: "bad".into(),
            message: format!("can't read {PARAMS}"),
        }));
        f.attempt().reply.send(Ok(reply)).unwrap();
        let ask = next(&asked);
        assert_eq!(ask.module, "notes", "whoever may replace is asked last");
        ask.answer(json!({"answer":"ops","ops":[
            {"op":"append","block":0,"text":format!(" again {RESULT}")}]}));
        let ask = next(&asked);
        assert_eq!(ask.module, "rules");
        ask.answer(json!({"answer":"ops","ops":[
            {"op":"replace","block":0,"value":KEPT},
            {"op":"replace_structured","value":{"key":KEPT}}]}));
        let delivery = f.delivery();
        delivered.push_str(delivery.value.as_str());
        f.save();
    }
    f.worker
        .send(WorkerMessage::Finished {
            activation_id: 1,
            result: ActivationResult::Failed(Failure::ScriptHostRejection {
                position: 1,
                message: KEPT.into(),
            }),
        })
        .unwrap();
    let result = f.terminal().to_string();
    let logs = format!("{:?}", logs.0.lock().unwrap());
    assert!(logs.contains("gave no usable answer"), "{logs}");
    let mut stored = Vec::new();
    for file in std::fs::read_dir(&dir).unwrap() {
        let path = file.unwrap().path();
        if !path.is_file() {
            continue;
        }
        match std::fs::read(&path) {
            Ok(bytes) => stored.extend(bytes),
            // Windows refuses to read a file that is locked in part
            // (ERROR_LOCK_VIOLATION), as SQLite's shared index and the lease
            // are while the store is open. Neither holds any content of a run.
            Err(error) if error.raw_os_error() == Some(33) => {
                let name = path.file_name().unwrap().to_string_lossy();
                assert!(
                    name.ends_with("-shm") || name.ends_with(".lease"),
                    "{name}: {error}"
                );
            }
            Err(error) => panic!("{}: {error}", path.display()),
        }
    }
    for (place, bytes) in [
        ("delivery", delivered.as_bytes()),
        ("result", result.as_bytes()),
        ("log", logs.as_bytes()),
        ("store", stored.as_slice()),
    ] {
        for marker in [RESULT, DATA, INPUT, PARAMS] {
            assert!(!has(bytes, marker), "{marker} is in the {place}");
        }
        // The search itself finds what is there.
        if place != "log" {
            assert!(has(bytes, KEPT), "the {place} has nothing of the call");
        }
    }
}

#[test]
fn twenty_calls_have_twenty_checks_side_by_side_and_a_slow_one_holds_up_none() {
    let f = Fixture::new();
    let asked = f.checked_by(json!([item(
        "rules",
        json!([before("validate", "refuse"), after("refuse", true)])
    )]));
    f.standard();
    for n in 0..20 {
        f.issue(n, "read", json!(n));
    }
    f.blocked(&Vec::from_iter(0..20));
    // All are asked about before anybody has answered.
    let mut before: BTreeMap<u64, Ask> = (0..20)
        .map(|_| {
            let ask = next(&asked);
            ask.is("rules", BEFORE, json!("validate"));
            (ask.call["input"].as_u64().unwrap(), ask)
        })
        .collect();
    assert_eq!(before.len(), 20);
    for (n, ask) in &before {
        assert_eq!(ask.call["tool_call_id"], n.to_string());
    }
    assert!(f.attempts.try_recv().is_err());
    let slow = before.remove(&0).unwrap();
    for ask in before.into_values() {
        ask.pass();
    }
    let mut after = BTreeMap::new();
    for _ in 1..20 {
        let sent = f.attempt();
        sent.reply.send(Ok(sent.input.clone())).unwrap();
        let ask = next(&asked);
        ask.is("rules", AFTER, Value::Null);
        after.insert(ask.call["tool_call_id"].as_str().unwrap().to_owned(), ask);
    }
    // Nineteen answers are checked at the same time, more than there are slots.
    assert_eq!(after.len(), 19);
    let slow_result = after.remove("19").unwrap();
    for (id, ask) in after {
        assert_eq!(ask.call["blocks"], json!([id]), "each its own answer");
        ask.pass();
        assert_eq!(f.delivery().position.to_string(), id);
    }
    slow.pass();
    let sent = f.attempt();
    assert_eq!(sent.input, 0);
    sent.reply.send(Ok(json!(0))).unwrap();
    next(&asked).pass();
    assert_eq!(f.delivery().position, 0);
    slow_result.pass();
    assert_eq!(f.delivery().position, 19);
    f.finish("null");
    assert_eq!(f.terminal()["status"], "completed");
}

#[test]
fn an_ended_run_sends_nothing_whatever_a_check_still_answers() {
    for ending in ["cancel", "restart", "wall"] {
        let f = Fixture::new();
        let asked = f.checked_by(json!([
            item("first", json!([before("validate", "refuse")])),
            item("rules", json!([before("validate", "refuse")])),
        ]));
        f.standard();
        f.issue(0, "read", json!({}));
        f.issue(1, "read", json!({}));
        f.blocked(&[0, 1]);
        let (a, b) = (next(&asked), next(&asked));
        match ending {
            "cancel" => drop(f.supervisor.cancel("r").unwrap()),
            "restart" => f.supervisor.stop_for_restart(),
            _ => f.clock.set(10_000),
        }
        let result = f.terminal();
        assert_eq!(result["call_count"], 2);
        a.pass();
        b.pass();
        assert!(
            asked.recv_timeout(Duration::from_millis(100)).is_err(),
            "{ending}: the next provider was asked"
        );
        assert!(f.attempts.try_recv().is_err(), "{ending} sent a call");
        f.assert_never_sent(0, Outcome::Cancelled);
        f.assert_never_sent(1, Outcome::Cancelled);
    }
}

/// The time between an answer and its record is short, and the safe side is to
/// say that nobody knows.
#[test]
fn a_run_that_ends_while_an_answer_is_checked_leaves_the_call_unknown() {
    let f = Fixture::new();
    let asked = f.checked_by(json!([item("rules", json!([after("refuse", true)]))]));
    f.standard();
    f.issue(0, "read", json!({}));
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    let ask = next(&asked);
    f.finish("42");
    f.console_handshake("finished");
    assert_eq!(
        f.supervisor.result("r").unwrap().unwrap()["status"],
        "running",
        "a finished program waits for the check"
    );
    f.supervisor.cancel("r").unwrap();
    let result = f.terminal();
    assert_eq!(result["calls"][0]["outcome"], "outcome_unknown");
    assert_eq!(result["status"], "completed");
    ask.pass();
}

/// Nobody has checked the answer, so it is not said how the call went. What it
/// cost is known all the same.
#[test]
fn a_run_that_ends_while_a_priced_answer_is_checked_still_pays_its_price() {
    for restart in [false, true] {
        let (f, ask) = priced_answer_in_check();
        if restart {
            f.supervisor.stop_for_restart();
        } else {
            f.supervisor.cancel("r").unwrap();
        }
        let result = f.terminal();
        assert_eq!(result["calls"][0]["outcome"], "outcome_unknown");
        assert_eq!(result["budgets"]["model_cost_usd"]["spent"], 0.07);
        ask.pass();
    }
}

/// The same when the answer only comes as the held call is taken back at the end.
#[test]
fn an_unchecked_answer_to_a_withdrawal_leaves_the_outcome_unknown() {
    let f = Fixture::new();
    let asked = f.checked_by(json!([item("rules", json!([after("refuse", false)]))]));
    let (_, pull) = f.provider_held();
    let supervisor = f.supervisor.clone();
    let cancelled = thread::spawn(move || supervisor.cancel("r").unwrap().unwrap());
    f.custody_attempt("tool.withdraw")
        .reply
        .send(Ok(
            json!({"answer":"completed","result_retained":true,"result":{"content":[{"type":"text","text":"SECRET"}]}}),
        ))
        .unwrap();
    let result = cancelled.join().unwrap();
    assert_eq!(result["calls"][0]["outcome"], "outcome_unknown");
    assert!(!result.to_string().contains("SECRET"));
    assert!(asked.try_recv().is_err(), "nobody is asked after the end");
    drop(pull);
}

#[test]
fn a_call_that_a_person_would_have_to_approve_is_refused_unasked() {
    for on_unavailable in ["refuse", "pass"] {
        let f = Fixture::new();
        let asked = f.checked_by(json!([item(
            "rules",
            json!([
                before("validate", "refuse"),
                before("approve", on_unavailable)
            ])
        )]));
        f.standard();
        f.issue(0, "read", json!({}));
        let error = f.caught(0);
        assert_eq!(error["code"], "step_hook_approval");
        assert_eq!(
            error["message"],
            "read isn't available in programs: a module asks a person to approve this tool's calls, and a program can't wait for that."
        );
        f.assert_never_sent(0, Outcome::Refused);
        assert!(asked.try_recv().is_err());
        assert!(f.attempts.try_recv().is_err());
    }
}

/// A module that is restarting is waited for first, so nobody is asked about a
/// call that can't go.
#[test]
fn a_check_comes_after_the_wait_for_a_restarting_module() {
    let f = Fixture::new();
    let asked = f.checked_by(json!([item(
        "rules",
        json!([before("validate", "refuse")])
    )]));
    f.provider_restart_wait(FAR_DEADLINE);
    assert!(asked.try_recv().is_err());
    f.host.notes_present.store(true, Ordering::SeqCst);
    f.catalog_notice();
    next(&asked).pass();
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    assert_eq!(json_of(&f.delivery()), json!(1));
}

/// So is the answer that a provider hands over when the call is taken back
/// because the person's time is used up.
#[test]
fn an_answer_at_the_last_moment_is_checked_too() {
    let f = Fixture::new();
    let asked = f.checked_by(json!([item("rules", json!([after("refuse", false)]))]));
    let (_, pull) = f.provider_held();
    f.clock.set(600_100);
    f.custody_attempt("tool.withdraw")
        .reply
        .send(Ok(
            json!({"answer":"completed","result_retained":true,"result":{"content":[{"type":"text","text":"SECRET"}]}}),
        ))
        .unwrap();
    let ask = next(&asked);
    assert_eq!(ask.call["blocks"], json!(["SECRET"]));
    assert!(f.parent.try_recv().is_err(), "nothing before the check");
    ask.answer(json!({"answer":"ops","ops":[{"op":"replace","block":0,"value":"[hidden]"}]}));
    assert_eq!(json_of(&f.delivery()), json!("[hidden]"));
    drop(pull);
}

/// The time of a check is the program's, also while another call waits for a
/// person.
#[test]
fn a_check_doesnt_spend_the_time_for_people() {
    let f = Fixture::new();
    let asked = f.checked_by(json!([item("rules", json!([after("refuse", true)]))]));
    let (call, pull) = f.provider_held();
    f.issue(1, "read", json!({}));
    f.attempt()
        .reply
        .send(Ok(text_result("x", json!({}))))
        .unwrap();
    let ask = next(&asked);
    f.blocked(&[0, 1]);
    f.clock.set(1_100);
    ask.pass();
    assert_eq!(f.delivery().position, 1);
    f.blocked(&[0]);
    f.clock.set(1_600);
    f.blocked(&[0]);
    let mut entry = late_entry(&call.key, "e1", text_result("y", json!({})));
    entry["settled_at"] = json!(1_600);
    pull.reply
        .send(Ok(late_page("i1", 1, vec![entry])))
        .unwrap();
    next(&asked).pass();
    f.delivery();
    f.custody_attempt("late_results.ack")
        .reply
        .send(Ok(json!({})))
        .unwrap();
    f.finish("null");
    assert_eq!(f.terminal()["person_wait_ms"], 500);
}

#[test]
fn the_report_says_each_thing_once_and_at_most_twenty() {
    let f = Fixture::new();
    f.host.content_results.store(true, Ordering::SeqCst);
    let asked = f.checked_by(json!([item("rules", json!([after("refuse", false)]))]));
    f.standard();
    for n in 0..60 {
        f.issue(n, "read", json!({}));
        f.attempt()
            .reply
            .send(Ok(text_result("t", json!({"n":n}))))
            .unwrap();
        next(&asked).answer(json!({"answer":"ops","ops":[
            {"op":"append","block":0,"text":format!(" note {}", n / 2)}]}));
        assert_eq!(json_of(&f.delivery()), json!(format!("t note {}", n / 2)));
    }
    f.finish("null");
    let result = f.terminal();
    let warnings = result["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 20);
    assert_eq!(
        warnings[0]["message"],
        "`read` gave its text only, because a check on it doesn't read data."
    );
    assert_eq!(warnings[1]["message"], "A check on `read` added:  note 0");
    assert_eq!(warnings[19]["message"], "A check on `read` added:  note 18");
}
