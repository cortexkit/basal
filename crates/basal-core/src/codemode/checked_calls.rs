//! The driver's side of the checks on a program's tool calls.
//!
//! The driver never waits for a check. Each call's providers are asked on a
//! thread of their own, which reports back with one event, as a tool's answer
//! does. Meanwhile the call is kept here:
//!
//! - before it goes out, it has no row and no in-flight slot, so a slow check
//!   holds up no other call;
//! - after it was answered, it has given up its slot. Its row still says that
//!   it was sent, so if Basal dies now, the call reads as unknown.
//!
//! A tool's answer stays in the memory of its thread until all checks have
//! seen it. Only what they leave is delivered, stored or reported.

use super::*;
use crate::codemode::step_hooks::{
    self, After, Before, CallFacts, HookCaller, HookChain, Remark, ToolAnswer,
};
use basal_host::flow_refusal::FlowRefusal;
use basal_host::tool_reply::Decoded;

/// The most lines about checks in one run's report.
const MAX_REMARKS: usize = 20;

/// The provider's words, or those of a decoder that quotes them, which no check
/// has seen.
const UNREADABLE: &str = "the tool's answer could not be read";

/// The calls of a run that wait for a check.
#[derive(Default)]
pub(super) struct Checking {
    /// Calls that may not go out yet.
    before: BTreeMap<u64, Waiting>,
    /// Checked calls that wait for an in-flight slot.
    passed: VecDeque<ReadyCall>,
    /// Calls that were answered.
    after: BTreeMap<u64, Answered>,
    /// Set when the run ends. The threads ask nobody after that.
    stopped: Arc<AtomicBool>,
    /// What the report has said already.
    reported: BTreeSet<String>,
}

struct Waiting {
    ready: ReadyCall,
    /// How much of the queue's byte limit its arguments take.
    counted: usize,
}

struct Answered {
    call: HostCall,
    tool: InFlightTool,
    kind: Kind,
    /// What a priced call is charged by. A check never changes it.
    cost: Option<Cost>,
}

/// What the tool answered with, apart from what the checks are shown.
enum Kind {
    Result,
    Refused {
        code: String,
    },
    Typed(Box<FlowRefusal>),
    /// The late answer that a held call was never carried out.
    NotStarted,
}

/// The end of one call's checks.
pub(super) struct Done {
    position: u64,
    verdict: Verdict,
    remarks: Vec<Remark>,
}

enum Verdict {
    Before(Before),
    After(After),
    /// The thread panicked.
    Lost,
}

impl Checking {
    pub fn is_idle(&self) -> bool {
        self.before.is_empty() && self.passed.is_empty() && self.after.is_empty()
    }

    /// Whether some call was sent and its answer isn't recorded yet.
    pub fn has_answers(&self) -> bool {
        !self.after.is_empty()
    }

    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
    }

    pub fn next_passed(&mut self) -> Option<ReadyCall> {
        self.passed.pop_front()
    }

    pub fn positions(&self) -> impl Iterator<Item = u64> + '_ {
        self.before
            .keys()
            .chain(self.after.keys())
            .copied()
            .chain(self.passed.iter().map(|ready| ready.call.position))
    }

    /// Takes out the calls that were never sent.
    pub fn take_unsent(&mut self) -> impl Iterator<Item = ReadyCall> + use<> {
        std::mem::take(&mut self.before)
            .into_values()
            .map(|waiting| waiting.ready)
            .chain(std::mem::take(&mut self.passed))
    }
}

/// Reaches the providers for one run, each over the run's own route to it.
struct RunHooks {
    transport: Arc<dyn Transport>,
    route: String,
    options: basal_host::transport::RunToolOptions,
    clock: Clock,
    /// When the run ends if nothing gives it more time.
    deadline_ms: i64,
}

impl HookCaller for RunHooks {
    fn call(
        &self,
        provider: &str,
        request: Value,
        budget: Duration,
    ) -> std::result::Result<Value, &'static str> {
        let left = self.deadline_ms.saturating_sub(self.clock.now_ms());
        if left <= 0 {
            return Err("run_over");
        }
        let mut options = self.options.clone();
        options.reply_timeout = budget.min(Duration::from_millis(left as u64));
        self.transport
            .hook_for_run(&self.route, provider, request, &options)
            // The provider's own words can quote what it was asked.
            .map_err(|error| match error {
                WireError::TimedOut(_) => "timed_out",
                WireError::Unreadable(_) => "unreadable",
                WireError::Unknown(_) | WireError::ScopeCut(_) => "connection_lost",
                WireError::Refused { code, .. } | WireError::RefusedDetails { code, .. } => {
                    // The daemon refuses the route itself in this way, too, and
                    // then the code is all that says why no check can work.
                    let code: String = code
                        .chars()
                        .take(64)
                        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
                        .collect();
                    tracing::warn!(provider, code, "a check of tool calls was refused");
                    "refused"
                }
                WireError::Typed(_)
                | WireError::NeverSent(_)
                | WireError::RouteRefused { .. }
                | WireError::CatalogWaiting => "unreachable",
            })
    }
}

/// The error of a tool that a program must not call, because a person would
/// have to approve each call.
pub(super) const NEEDS_APPROVAL: &str = "step_hook_approval";

impl Driver {
    fn checked_tool(&self, call: &HostCall) -> &super::super::admission::Tool {
        &self.start.tools[tool_name(call)]
    }

    fn checks_call(&self, call: &HostCall) -> bool {
        self.start
            .checks
            .as_ref()
            .is_some_and(|checks| checks.plan.checks_call(&self.checked_tool(call).op))
    }

    pub(super) fn checks_result(&self, call: &HostCall) -> bool {
        self.start
            .checks
            .as_ref()
            .is_some_and(|checks| checks.plan.checks_result(&self.checked_tool(call).op))
    }

    /// Asks the providers about `position` on a new thread.
    fn ask(
        &self,
        call: &HostCall,
        ask: impl FnOnce(&HookChain<'_>) -> (Verdict, Vec<Remark>) + Send + 'static,
    ) -> std::io::Result<()> {
        let position = call.position;
        let checks = self.start.checks.clone().expect("a run with checks");
        let facts = CallFacts {
            run_id: self.run.run_id.clone(),
            call_id: position.to_string(),
            call_key: store::call_key(&self.run.run_id, position),
            tool: self.checked_tool(call).op.clone(),
        };
        let hooks = RunHooks {
            transport: self.shared.transport.clone(),
            route: self.key(),
            options: self.custody_options(),
            clock: self.shared.clock.clone(),
            deadline_ms: self
                .start
                .wall_deadline_ms
                .saturating_add(self.person_wait_ms),
        };
        let stopped = self.checking.stopped.clone();
        let events = self.event_tx.clone();
        #[cfg(test)]
        self.shared.check_threads.fetch_add(1, Ordering::SeqCst);
        thread::Builder::new()
            .name(format!("{}:check", self.key()))
            .spawn(move || {
                let chain = HookChain {
                    plan: &checks.plan,
                    caller: &hooks,
                    call: &facts,
                    stopped: &stopped,
                };
                let (verdict, remarks) =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| ask(&chain)))
                        .unwrap_or((Verdict::Lost, Vec::new()));
                let _ = events.send(Event::Checked(Box::new(Done {
                    position,
                    verdict,
                    remarks,
                })));
            })
            .map(|_| ())
    }

    /// Lets a call that may go take a slot, after its checks if it has any.
    pub(super) fn check_or_place(&mut self, ready: ReadyCall) -> Result<()> {
        if !self.checks_call(&ready.call) {
            self.place(ready);
            return Ok(());
        }
        let mut counted = 0;
        // As many calls as there are slots may hold arguments of any size, as
        // they may without checks. The others share the queue's limit.
        if self.checking.before.len() + self.in_flight >= IN_FLIGHT {
            counted = ready.call.args.as_str().len();
            if self.queued_bytes.saturating_add(counted) > QUEUED_BYTES {
                self.placing = None;
                return self.queue_full(ready.call);
            }
        }
        let input = ready.input.clone();
        let asked = self.ask(&ready.call, move |chain| {
            let (before, remarks) = chain.before(input);
            (Verdict::Before(before), remarks)
        });
        if asked.is_err() {
            return self.not_checked(ready.call, None);
        }
        self.placing = None;
        self.queued_bytes += counted;
        self.checking
            .before
            .insert(ready.call.position, Waiting { ready, counted });
        Ok(())
    }

    /// Refuses a call that nobody could check, `provider` being who didn't
    /// answer.
    fn not_checked(&mut self, call: HostCall, provider: Option<String>) -> Result<()> {
        let tool = tool_name(&call);
        let message = match provider {
            Some(provider) => {
                format!("The check `{provider}` didn't answer, so `{tool}` was not called.")
            }
            None => format!("The check of this call failed, so `{tool}` was not called."),
        };
        self.refuse(
            call,
            Outcome::Refused,
            step_hooks::BEFORE_UNAVAILABLE,
            &message,
            true,
        )
    }

    /// Goes on with a call whose checks are over.
    pub(super) fn checked(&mut self, done: Done) -> Result<()> {
        let Done {
            position,
            verdict,
            remarks,
        } = done;
        if let Some(answered) = self.checking.after.remove(&position) {
            self.account_time();
            self.report(&answered.call, remarks);
            let mut mapped = settled(&answered, verdict);
            if self.tool_aliases.contains_key(&position) {
                mapped.value = mapped.value.map(ability_text);
            }
            return self.conclude(&answered.call, mapped, answered.cost);
        }
        // Asked first: if the run is over, its end stores this call as one that
        // was never sent.
        if self.wall()? {
            return Ok(());
        }
        let Some(Waiting { mut ready, counted }) = self.checking.before.remove(&position) else {
            return Ok(());
        };
        self.queued_bytes -= counted;
        self.report(&ready.call, remarks);
        let Verdict::Before(before) = verdict else {
            return self.not_checked(ready.call, None);
        };
        match before {
            Before::Go { changed } => {
                if let Some((input, by)) = changed
                    && let Err(mapped) = self.change_input(&mut ready, input, &by)
                {
                    return self.refuse_input(ready.call, *mapped);
                }
                if self.in_flight < IN_FLIGHT && self.checking.passed.is_empty() {
                    self.place(ready);
                } else {
                    self.checking.passed.push_back(ready);
                }
                Ok(())
            }
            Before::Denied { text } => self.refuse(
                ready.call,
                Outcome::Refused,
                step_hooks::DENIED,
                &text,
                true,
            ),
            Before::Unavailable { provider } => self.not_checked(ready.call, Some(provider)),
            Before::Dropped => self.not_checked(ready.call, None),
        }
    }

    /// Gives a call the input that a check made of it, if the tool can take
    /// that input.
    fn change_input(
        &self,
        ready: &mut ReadyCall,
        mut input: Value,
        by: &[String],
    ) -> std::result::Result<(), Box<Mapped>> {
        let name = tool_name(&ready.call);
        let tool = &self.start.tools[name];
        let mut shown = input.clone();
        if ready.classify_cost && input.is_object() {
            // The program's own limit for this call holds. The run's is applied
            // when the start is recorded.
            if let Some(cap) = ready.input.get("max_cost_usd").and_then(Value::as_f64) {
                crate::classify_cost::clamp(&mut input, cap);
            }
            shown = input.clone();
            if shown.get("max_cost_usd").is_none() {
                shown["max_cost_usd"] = 0.into();
            }
        }
        let by = by.join("`, `");
        if !tool.input_schema.is_valid(&shown) {
            let mut mapped = invalid_input(name, &tool.input_schema, Ok(&shown));
            mapped.message = format!(
                "The check `{by}` changed the input, and the tool doesn't take it as it is now, so the call was not sent. {}",
                mapped.message
            );
            return Err(mapped.into());
        }
        ready.call.args = JsonText::new(input.to_string()).map_err(|_| {
            Mapped::rejected(
                Outcome::Refused,
                "invalid_input",
                &format!(
                    "The check `{by}` made the input longer than 1 MiB, so the call was not sent."
                ),
            )
        })?;
        ready.input = input;
        Ok(())
    }

    /// Has a tool's answer checked before anybody gets it.
    pub(super) fn check_answer(&mut self, call: HostCall, answer: Decoded) -> Result<()> {
        let cost = self.priced(&call).then(|| {
            let held::Reply::Final(result) = answer.clone().into_reply() else {
                unreachable!("a held reply is no answer")
            };
            let reported = reported_cost(&result);
            cost_of(&map_answer_inner(result, false), reported)
        });
        let answer = match answer {
            Decoded::Value(value) => ToolAnswer::Value(value),
            Decoded::Result(result) => ToolAnswer::Result(result),
            Decoded::Unreadable(_) | Decoded::Held { .. } => {
                return self.settle_answer(Answer {
                    call,
                    result: Err(WireError::Unreadable(UNREADABLE.into())),
                    from_tool: true,
                });
            }
        };
        self.check_result(call, answer, Kind::Result, cost)
    }

    /// Has the refusal of a call checked, if it came as an answer. A failure to
    /// get an answer holds none of the tool's words, and neither does a refusal
    /// that ends the run.
    pub(super) fn check_refusal(&mut self, mut answer: Answer) -> Result<()> {
        let mapped = map_tool_answer(
            answer.result.clone(),
            self.tool_calls.get(&answer.call.position),
            answer.from_tool,
        );
        let answered = !mapped.scope_loss && mapped.outcome != Outcome::OutcomeUnknown;
        let (asked, kind) = match &answer.result {
            Err(WireError::Refused { code, message }) if answered => (
                ToolAnswer::Refused {
                    message: message.clone(),
                    detail: None,
                },
                Kind::Refused { code: code.clone() },
            ),
            Err(WireError::RefusedDetails {
                code,
                message,
                detail,
            }) if answered => (
                ToolAnswer::Refused {
                    message: message.clone(),
                    detail: Some(detail.clone()),
                },
                Kind::Refused { code: code.clone() },
            ),
            // The daemon says of a restarting module that it never got the call.
            Err(WireError::Typed(refusal))
                if answered && refusal.reason != RefusalReason::ModuleReloading =>
            {
                (
                    ToolAnswer::Refused {
                        message: mapped.message.clone(),
                        detail: None,
                    },
                    Kind::Typed(Box::new(refusal.clone())),
                )
            }
            _ => {
                if let Err(WireError::Unreadable(message)) = &mut answer.result {
                    *message = UNREADABLE.into();
                }
                return self.settle_answer(answer);
            }
        };
        let cost = self.priced(&answer.call).then(|| cost_of(&mapped, None));
        self.check_result(answer.call, asked, kind, cost)
    }

    /// Has the late answer of a held call checked.
    pub(super) fn check_late(&mut self, call: HostCall, read: held::Late) -> Result<()> {
        let unknown = match read {
            held::Late::Reply(answer) => return self.check_answer(call, answer),
            held::Late::NotStarted { reason, detail } => {
                let cost = self.priced(&call).then_some(Cost::NeverRan);
                let asked = ToolAnswer::Refused {
                    message: reason.unwrap_or_else(|| held::DID_NOT_START.into()),
                    detail,
                };
                return self.check_result(call, asked, Kind::NotStarted, cost);
            }
            // Neither has a result. What a provider says instead is left out.
            held::Late::Reduced(_) => held::Late::Reduced(None),
            held::Late::Expired => held::Late::Expired,
        };
        let (mapped, reported) = map_late(unknown, None);
        self.settle(&call, mapped, reported)
    }

    /// Ends the calls that were answered while the end of the run cuts off
    /// their checks. Nobody may learn from an unchecked answer how the call
    /// went, so its outcome is unknown, unless it says that the call never
    /// started. What it cost is no part of the answer that a check decides on,
    /// so that is charged as reported.
    pub(super) fn end_unchecked(&mut self) {
        let at = self.shared.clock.now_ms();
        for (position, answered) in std::mem::take(&mut self.checking.after) {
            let (outcome, code) = match answered.kind {
                Kind::NotStarted => (Outcome::Withdrawn, held::NOT_STARTED),
                _ => (Outcome::OutcomeUnknown, store::NO_OUTCOME),
            };
            self.unsaved.call(UnsavedCall::Settled {
                position,
                end: CallEnd {
                    outcome,
                    code: Some(code.into()),
                    at,
                    cost: answered.cost,
                },
            });
        }
    }

    fn check_result(
        &mut self,
        call: HostCall,
        answer: ToolAnswer,
        kind: Kind,
        cost: Option<Cost>,
    ) -> Result<()> {
        self.account_time();
        let Some(tool) = self.release_flight(call.position) else {
            return Ok(());
        };
        let accepts = self
            .start
            .checks
            .as_ref()
            .and_then(|checks| checks.accepts(tool_name(&call)))
            .map(<[_]>::to_vec);
        let asked = self.ask(&call, move |chain| {
            let (after, remarks) = chain.after(answer, accepts.as_deref());
            (Verdict::After(after), remarks)
        });
        let answered = Answered {
            call,
            tool,
            kind,
            cost,
        };
        if asked.is_err() {
            let mapped = settled(&answered, Verdict::Lost);
            return self.conclude(&answered.call, mapped, answered.cost);
        }
        self.checking.after.insert(answered.call.position, answered);
        Ok(())
    }

    /// Adds to the run's report what its reader should know about the checks,
    /// each thing once. An ability has the name there that the program called it
    /// by.
    fn report(&mut self, call: &HostCall, remarks: Vec<Remark>) {
        if remarks.is_empty() {
            return;
        }
        let tool = self
            .tool_aliases
            .get(&call.position)
            .map_or_else(|| tool_name(call), String::as_str)
            .to_owned();
        for remark in remarks {
            if self.checking.reported.len() >= MAX_REMARKS
                || !self.checking.reported.insert(remark.key(&tool))
            {
                continue;
            }
            let Ok(mut warnings) = serde_json::from_str::<Vec<Value>>(&self.run.warnings) else {
                return;
            };
            if warnings.len() < 256 && self.run.warnings.len() < 65_536 {
                warnings.push(json!({"code":"step_hook","message":remark.text(&tool)}));
                self.run.warnings = serde_json::to_string(&warnings).unwrap();
                self.output_changed();
            }
        }
    }
}

/// What the program gets of a call that was answered and then checked.
fn settled(answered: &Answered, verdict: Verdict) -> Mapped {
    let Answered { tool, kind, .. } = answered;
    let after = match verdict {
        Verdict::After(after) => after,
        Verdict::Before(_) | Verdict::Lost => After::Dropped,
    };
    match after {
        After::Value(value) => map_tool_answer(Ok(value), Some(tool), true),
        After::Failed {
            code: own_code,
            message,
            detail,
        } => {
            let code = match kind {
                Kind::NotStarted => {
                    let mut mapped =
                        Mapped::rejected(Outcome::Withdrawn, held::NOT_STARTED, &message);
                    mapped.detail = detail;
                    return mapped;
                }
                Kind::Typed(refusal) => {
                    let mut refusal = refusal.clone();
                    refusal.message = Some(message.into());
                    return map_tool_answer(Err(WireError::Typed(*refusal)), Some(tool), true);
                }
                Kind::Refused { code } => code.clone(),
                Kind::Result => own_code.unwrap_or_else(|| "tool_error".into()),
            };
            let error = match detail {
                Some(detail) => WireError::RefusedDetails {
                    code,
                    message,
                    detail,
                },
                None => WireError::Refused { code, message },
            };
            map_tool_answer(Err(error), Some(tool), true)
        }
        After::TooLong => Mapped::rejected(
            Outcome::Error,
            "value_too_large",
            "provider answer exceeded 1 MiB",
        ),
        After::Unavailable { provider } => withheld(answered, Some(&provider)),
        After::Dropped => withheld(answered, None),
    }
}

/// The error in place of an answer that nobody could check.
fn withheld(answered: &Answered, provider: Option<&str>) -> Mapped {
    if matches!(answered.kind, Kind::NotStarted) {
        return Mapped::rejected(Outcome::Withdrawn, held::NOT_STARTED, held::DID_NOT_START);
    }
    let check = match provider {
        Some(provider) => format!("the check `{provider}` of its result didn't answer"),
        None => "the check of its result failed".into(),
    };
    let mut mapped = Mapped::rejected(
        Outcome::Error,
        step_hooks::AFTER_UNAVAILABLE,
        &format!(
            "`{}` was called and answered, but {check}, so the answer is withheld. Calling it again would repeat what it did.",
            tool_name(&answered.call)
        ),
    );
    mapped.detail = Some(json!({"call":"completed"}));
    mapped
}

/// A program that calls an ability by its own name gets the `result` in the
/// answer. A text in place of the data has none, so it is put there.
fn ability_text(value: JsonText) -> JsonText {
    if !value.as_str().starts_with('"') {
        return value;
    }
    JsonText::new(format!(r#"{{"result":{}}}"#, value.as_str())).unwrap_or(value)
}

fn tool_name(call: &HostCall) -> &str {
    let CallKind::Tool { name } = &call.kind else {
        unreachable!("only tool calls are checked")
    };
    name
}
