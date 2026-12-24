//! Plugins that check the tool calls of a program.
//!
//! A session's plan can name plugins, called providers here, that are asked
//! about its tool calls: before a call (`pre_tool`), where they can change its
//! input or refuse it, and about its result (`post_tool`), where they can add
//! to the text and, if the person allowed it, replace it. The runner asks them
//! for the calls a model makes, and Basal asks them for the calls of a program.
//!
//! [`HookPlan`] is what there is to ask, fixed when the program starts.
//! [`HookChain`] asks for one call, one provider after the other, through a
//! [`HookCaller`]. Neither knows how a program is run or how a provider is
//! reached. The rules are those of `step-transform-provider/v2`, and wherever
//! its crate can decide something, it does.
//!
//! What a provider was asked and what it answered can hold secrets, and so can
//! a subscription's parameters. None of it is logged here, and an error text
//! names a provider at most.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use cortexkit_role_llm_runner::tool_result_limit::{AddedTextTooLong, HookedResult};
use cortexkit_role_step_transform_provider::answer::{
    HookAnswer, Operation, apply_to_result, check_answer, check_post_tool_grant,
};
use cortexkit_role_step_transform_provider::errors::runner_codes::tool_result_reasons;
use cortexkit_role_step_transform_provider::grant::{
    USER_GRANTS_FIELD, UserGrant, plan_user_grants,
};
use cortexkit_role_step_transform_provider::hook::{HookCall, Subject};
use cortexkit_role_step_transform_provider::subscription::{
    Hook, OnUnavailable, Op, Phase, Subscription, hook_order,
};
use cortexkit_role_tool_provider::result::{ContentPart, ToolResult};
use serde_json::{Map, Value};

use super::names::program_name;

/// The longest that one provider may take, whatever its subscription says.
const MAX_BUDGET: Duration = Duration::from_secs(30);

/// How much of a text that a provider added to a result the report repeats.
const REPORTED_TEXT_BYTES: usize = 1024;

pub(super) const DENIED: &str = tool_result_reasons::PRE_TOOL_DENIED;
pub(super) const BEFORE_UNAVAILABLE: &str = tool_result_reasons::PRE_TOOL_UNAVAILABLE;
pub(super) const AFTER_UNAVAILABLE: &str = tool_result_reasons::POST_TOOL_UNAVAILABLE;

/// The providers of a session that its programs' tool calls go by, as they
/// stood when the program started.
///
/// Its `Debug` leaves out the parameters, which can hold secrets.
pub(super) struct HookPlan {
    plan_id: String,
    items: Vec<Item>,
    grants: Vec<UserGrant>,
}

/// One provider with the preset and parameters that the plan has for it.
struct Item {
    provider: String,
    preset: Option<String>,
    params: Map<String, Value>,
    subscriptions: Vec<Subscription>,
}

impl std::fmt::Debug for HookPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HookPlan")
            .field("providers", &self.providers())
            .field("subscriptions", &self.subscriptions())
            .finish_non_exhaustive()
    }
}

/// The checks of a program's calls: whom to ask, and what the tools allow.
#[derive(Debug)]
pub(super) struct Checks {
    pub plan: HookPlan,
    /// By the program's name for the tool, what may be done to its results.
    /// A tool that isn't here allows everything.
    accepts: BTreeMap<String, Vec<Op>>,
}

impl Checks {
    /// `result_ops` has the tools by the names in the session's catalog.
    pub fn new(plan: HookPlan, result_ops: BTreeMap<String, Vec<String>>) -> Self {
        let accepts = result_ops
            .into_iter()
            .map(|(tool, ops)| {
                let ops = ops.iter().map(|op| Op::parse(op)).collect();
                (program_name(&tool).into_owned(), ops)
            })
            .collect();
        Self { plan, accepts }
    }

    pub fn accepts(&self, tool: &str) -> Option<&[Op]> {
        self.accepts.get(tool).map(Vec::as_slice)
    }
}

impl HookPlan {
    /// Reads the `step_hooks` of a program's start. One part that can't be read
    /// makes the whole unreadable, because a check must never be left out
    /// silently. The error names that part, and never repeats what is in it.
    pub fn decode(value: &Value) -> Result<Self, String> {
        let fields = value.as_object().ok_or("step_hooks is not an object")?;
        let plan_id = fields
            .get("plan_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or("step_hooks.plan_id is not a text")?;
        let items = fields
            .get("items")
            .and_then(Value::as_array)
            .ok_or("step_hooks.items is not a list")?
            .iter()
            .enumerate()
            .map(|(index, item)| Item::decode(index, item))
            .collect::<Result<_, _>>()?;
        let grants = plan_user_grants(fields)
            .map_err(|_| format!("step_hooks.{USER_GRANTS_FIELD} has an unreadable entry"))?;
        Ok(Self {
            plan_id: plan_id.into(),
            items,
            grants,
        })
    }

    /// Whether there is nobody to ask, for any call.
    pub fn is_empty(&self) -> bool {
        self.items.iter().all(|item| item.subscriptions.is_empty())
    }

    pub fn providers(&self) -> BTreeSet<&str> {
        self.items
            .iter()
            .map(|item| item.provider.as_str())
            .collect()
    }

    pub fn subscriptions(&self) -> usize {
        self.items.iter().map(|item| item.subscriptions.len()).sum()
    }

    /// Whether some provider wants a person to approve the calls of `tool`,
    /// which is the module's own name for it.
    pub fn asks_a_person(&self, tool: &str) -> bool {
        self.asks(&Hook::PreTool, Some(&Phase::Approve), tool)
    }

    /// Whether some provider is asked before a call of `tool`.
    pub fn checks_call(&self, tool: &str) -> bool {
        self.asks(&Hook::PreTool, Some(&Phase::Mutate), tool)
            || self.asks(&Hook::PreTool, Some(&Phase::Validate), tool)
    }

    /// Whether some provider is asked about the results of `tool`.
    pub fn checks_result(&self, tool: &str) -> bool {
        self.asks(&Hook::PostTool, None, tool)
    }

    fn asks(&self, hook: &Hook, phase: Option<&Phase>, tool: &str) -> bool {
        self.items
            .iter()
            .flat_map(|item| &item.subscriptions)
            .any(|subscription| covers(subscription, hook, phase, tool))
    }

    /// Whom to ask, in the order of asking.
    fn matching(&self, hook: &Hook, phase: Option<&Phase>, tool: &str) -> Vec<Step<'_>> {
        let providers: Vec<&str> = self
            .items
            .iter()
            .map(|item| item.provider.as_str())
            .collect();
        let mut steps = Vec::new();
        for index in hook_order(&providers, hook, Some(tool), &self.grants) {
            let item = &self.items[index];
            for subscription in &item.subscriptions {
                if covers(subscription, hook, phase, tool) {
                    steps.push(Step { item, subscription });
                }
            }
        }
        steps
    }
}

impl Item {
    fn decode(index: usize, value: &Value) -> Result<Self, String> {
        let place = format!("step_hooks.items[{index}]");
        let provider = value
            .get("provider")
            .and_then(Value::as_str)
            .filter(|id| {
                (1..=256).contains(&id.len())
                    && !id.chars().any(|c| c.is_whitespace() || c.is_control())
            })
            .ok_or_else(|| format!("{place} names no provider"))?;
        let place = format!("{place} ({provider})");
        let preset = match value.get("preset") {
            None | Some(Value::Null) => None,
            Some(Value::String(preset)) => Some(preset.clone()),
            Some(_) => return Err(format!("{place} has a preset that is not a text")),
        };
        let params = match value.get("params") {
            None => Map::new(),
            Some(Value::Object(params)) => params.clone(),
            Some(_) => return Err(format!("{place} has params that are not an object")),
        };
        let subscriptions = value
            .get("subscriptions")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("{place} has no list of subscriptions"))?
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let subscription: Subscription = serde_json::from_value(value.clone())
                    .map_err(|_| format!("{place}, subscription {index}: malformed"))?;
                subscription.check().map_err(|problem| {
                    format!("{place}, subscription {index}: {}", problem.name())
                })?;
                Ok(subscription)
            })
            .collect::<Result<_, String>>()?;
        Ok(Self {
            provider: provider.into(),
            preset,
            params,
            subscriptions,
        })
    }
}

fn covers(subscription: &Subscription, hook: &Hook, phase: Option<&Phase>, tool: &str) -> bool {
    subscription.hook == *hook
        && subscription.phase.as_ref() == phase
        && subscription
            .tools
            .as_ref()
            .is_none_or(|tools| tools.iter().any(|name| name == tool))
}

/// One provider to ask, by one of its subscriptions.
struct Step<'a> {
    item: &'a Item,
    subscription: &'a Subscription,
}

/// Reaches a provider.
pub(super) trait HookCaller {
    /// Sends `request`, the hook call as the contract has it, and returns the
    /// answer. It must return within `budget`. The error says why there is no
    /// answer, in a word that is safe to log.
    fn call(&self, provider: &str, request: Value, budget: Duration)
    -> Result<Value, &'static str>;
}

/// What the providers are told about the call they are asked about.
pub(super) struct CallFacts {
    /// The program's run.
    pub run_id: String,
    /// The call's position in the run, which names it in every hook.
    pub call_id: String,
    /// The key the call is sent with.
    pub call_key: String,
    /// The module's own name for the tool.
    pub tool: String,
}

/// Asks the providers of one call, one after the other.
pub(super) struct HookChain<'a> {
    pub plan: &'a HookPlan,
    pub caller: &'a dyn HookCaller,
    pub call: &'a CallFacts,
    /// Set once the program has ended. Nobody is asked after that.
    pub stopped: &'a AtomicBool,
}

/// What became of a call before it was sent.
pub(super) enum Before {
    /// The call may go. `changed` has the new input and who changed it.
    Go {
        changed: Option<(Value, Vec<String>)>,
    },
    /// A provider refused the call, with its own text.
    Denied { text: String },
    /// A provider gave no usable answer, and without one the call may not go.
    Unavailable { provider: String },
    /// The program ended meanwhile.
    Dropped,
}

/// What a call was answered with.
pub(super) enum ToolAnswer {
    /// The answer of a tool that doesn't speak `tool-result/v1`: any JSON.
    Value(Value),
    Result(ToolResult),
    /// The module refused the call.
    Refused {
        message: String,
        detail: Option<Value>,
    },
}

/// What a program gets of an answer.
pub(super) enum After {
    Value(Value),
    Failed {
        /// The code in the tool's own result, if it is one.
        code: Option<String>,
        message: String,
        detail: Option<Value>,
    },
    /// A provider gave no usable answer, so the tool's result is withheld.
    Unavailable {
        provider: String,
    },
    /// What the providers added is over the size limit by itself.
    TooLong,
    /// The program ended meanwhile.
    Dropped,
}

/// Something about a checked call that the reader of the run should know.
pub(super) enum Remark {
    /// The program got a result's text without its data, because a provider
    /// doesn't read data, or because the data was too large to be read.
    TextOnly { too_large: bool },
    /// The text was longer than a provider can read, so its end is missing.
    Cut { given: usize, whole: usize },
    /// A provider added this to the result. A program that uses only the data
    /// would never show it to anybody.
    Added { text: String },
    /// A provider gave no usable answer, and its subscription says that the
    /// call goes on without it.
    LetThrough { provider: String },
}

impl Remark {
    /// The same for remarks that are worth saying only once in a run.
    pub fn key(&self, tool: &str) -> String {
        match self {
            Self::TextOnly { too_large } => format!("text:{too_large}:{tool}"),
            Self::Cut { .. } => format!("cut:{tool}"),
            Self::Added { .. } => format!("added:{}", self.text(tool)),
            Self::LetThrough { provider } => format!("through:{provider}:{tool}"),
        }
    }

    pub fn text(&self, tool: &str) -> String {
        match self {
            Self::TextOnly { too_large: false } => {
                format!("`{tool}` gave its text only, because a check on it doesn't read data.")
            }
            Self::TextOnly { too_large: true } => format!(
                "`{tool}` gave its text only, because its data was too large for a check on it."
            ),
            Self::Cut { given, whole } => format!(
                "`{tool}` gave the first {} of {}, because a check can't read more.",
                size(*given),
                size(*whole)
            ),
            Self::Added { text } => {
                let shown = basal_proto::utf8_prefix(text, REPORTED_TEXT_BYTES);
                let more = if shown.len() < text.len() { "…" } else { "" };
                format!("A check on `{tool}` added: {shown}{more}")
            }
            Self::LetThrough { provider } => format!(
                "The check `{provider}` didn't answer for `{tool}`, and its rule lets the call through."
            ),
        }
    }
}

/// `3355443` as `3.2 MiB`.
fn size(bytes: usize) -> String {
    const MIB: f64 = 1024.0 * 1024.0;
    format!("{:.1} MiB", bytes as f64 / MIB)
}

impl HookChain<'_> {
    /// Asks before the call goes out: first those who may change the input,
    /// each with the input as the one before left it, then those who may only
    /// refuse, about the final input.
    pub fn before(&self, input: Value) -> (Before, Vec<Remark>) {
        let mut remarks = Vec::new();
        let mut input = input;
        let mut changed_by = Vec::new();
        for phase in [Phase::Mutate, Phase::Validate] {
            for step in self
                .plan
                .matching(&Hook::PreTool, Some(&phase), &self.call.tool)
            {
                if self.stopped.load(Ordering::SeqCst) {
                    return (Before::Dropped, remarks);
                }
                let subject = Subject::PreTool {
                    step_id: self.call.run_id.clone(),
                    phase: phase.clone(),
                    tool: self.call.tool.clone(),
                    tool_call_id: self.call.call_id.clone(),
                    call_key: None,
                    input: input.clone(),
                };
                match self.ask(&step, subject, None) {
                    Ok(HookAnswer::Mutate { input: new, .. }) if new != input => {
                        input = new;
                        changed_by.push(step.item.provider.clone());
                    }
                    Ok(HookAnswer::Deny { text }) => return (Before::Denied { text }, remarks),
                    Ok(_) => {}
                    Err(why) => {
                        let provider = self.unavailable(&step, why);
                        if step.subscription.on_unavailable != OnUnavailable::Pass {
                            return (Before::Unavailable { provider }, remarks);
                        }
                        remarks.push(Remark::LetThrough { provider });
                    }
                }
            }
        }
        let changed = (!changed_by.is_empty()).then_some((input, changed_by));
        (Before::Go { changed }, remarks)
    }

    /// Asks about what the call was answered with. `accepts` lists what may be
    /// done to this tool's results; nothing there means everything may.
    pub fn after(&self, answer: ToolAnswer, accepts: Option<&[Op]>) -> (After, Vec<Remark>) {
        let mut checked = Checked::new(answer);
        let mut remarks = Vec::new();
        for step in self.plan.matching(&Hook::PostTool, None, &self.call.tool) {
            if self.stopped.load(Ordering::SeqCst) {
                return (After::Dropped, remarks);
            }
            if let Err(why) = self.ask_about(&step, &mut checked, accepts) {
                let provider = self.unavailable(&step, why);
                if step.subscription.on_unavailable != OnUnavailable::Pass {
                    return (After::Unavailable { provider }, remarks);
                }
                checked.result.hook_unavailable();
                remarks.push(Remark::LetThrough { provider });
            }
        }
        checked.finish(remarks)
    }

    fn ask_about(
        &self,
        step: &Step<'_>,
        checked: &mut Checked,
        accepts: Option<&[Op]>,
    ) -> Result<(), &'static str> {
        let reads_data = step.subscription.reads_structured;
        let sent = if reads_data {
            checked.result.request_with_data()
        } else {
            checked.result.blocks_for_hook()
        }
        .map_err(|_| "added_text_too_long")?;
        if checked.data_missing.is_none() && (sent.structured_omitted || !reads_data) {
            checked.data_missing = Some(sent.structured_omitted);
        }
        let subject = Subject::post_tool(
            &self.call.run_id,
            &self.call.tool,
            &self.call.call_id,
            sent.blocks,
            checked.failed,
        )
        .with_call_key(&self.call.call_key)
        .with_cut(sent.cut)
        .with_structured(sent.structured, sent.structured_omitted);
        if let HookAnswer::Ops { ops } = self.ask(step, subject, accepts)? {
            apply_to_result(&mut checked.result, &ops).map_err(|problem| problem.name())?;
            for op in ops {
                match op {
                    Operation::Prepend { text, .. } | Operation::Append { text, .. } => {
                        checked.added.push(text);
                    }
                    Operation::ReplaceStructured { value: None, .. } => {
                        checked.data_removed = true;
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    /// Asks one provider. An answer that it may not give counts as none.
    fn ask(
        &self,
        step: &Step<'_>,
        subject: Subject,
        accepts: Option<&[Op]>,
    ) -> Result<HookAnswer, &'static str> {
        let Step { item, subscription } = step;
        let call = HookCall::new(subject)
            .with_item(item.preset.clone(), item.params.clone())
            .with_plan_id(&self.plan.plan_id);
        let request = serde_json::to_value(&call).map_err(|_| "not_encodable")?;
        let budget = Duration::from_millis(subscription.budget_ms).min(MAX_BUDGET);
        let reply = self.caller.call(&item.provider, request, budget)?;
        let answer: HookAnswer = serde_json::from_value(reply).map_err(|_| "unreadable")?;
        check_answer(&call.subject, &subscription.ops, accepts, &answer)
            .and_then(|()| {
                check_post_tool_grant(&call.subject, &item.provider, &self.plan.grants, &answer)
            })
            .map_err(|problem| problem.name())?;
        Ok(answer)
    }

    /// Logs that a provider gave no usable answer, and returns its name.
    fn unavailable(&self, step: &Step<'_>, why: &'static str) -> String {
        tracing::warn!(
            run_id = %self.call.run_id,
            provider = %step.item.provider,
            hook = step.subscription.hook.as_str(),
            why,
            "a check of a program's tool call gave no usable answer"
        );
        step.item.provider.clone()
    }
}

/// An answer on its way through the providers. Nothing of it may be stored,
/// logged or shown before [`Checked::finish`], because the next provider may
/// still take something out.
struct Checked {
    result: HookedResult,
    /// The JSON answer that `result` has as its only block, with that block.
    value: Option<(Value, String)>,
    failed: bool,
    code: Option<String>,
    /// The size of the tool's own text.
    whole: usize,
    had_data: bool,
    /// Why the program can't have the data: whether it was too large for a
    /// provider rather than unread by one.
    data_missing: Option<bool>,
    /// A provider took the data out on purpose.
    data_removed: bool,
    added: Vec<String>,
}

impl Checked {
    fn new(answer: ToolAnswer) -> Self {
        let mut value = None;
        let result = match answer {
            ToolAnswer::Value(answer) => {
                let block = answer.to_string();
                value = Some((answer, block.clone()));
                ToolResult::new(vec![ContentPart::text(block)])
            }
            ToolAnswer::Result(result) => result,
            ToolAnswer::Refused { message, detail } => {
                let mut result = ToolResult::new(vec![ContentPart::text(message)]);
                result.is_error = Some(true);
                // The contract has a place for an object only. Other detail
                // can't be shown to a provider, so nobody gets it.
                if let Some(Value::Object(detail)) = detail {
                    result.structured_content = Some(detail);
                }
                result
            }
        };
        Self {
            value,
            failed: result.is_error == Some(true),
            code: result.error_code.clone(),
            whole: result
                .content
                .iter()
                .map(|part| match part {
                    ContentPart::Text { text } => text.len(),
                    _ => 0,
                })
                .sum(),
            had_data: result.structured_content.is_some(),
            data_missing: None,
            data_removed: false,
            added: Vec::new(),
            result: HookedResult::new(result),
        }
    }

    fn finish(mut self, mut remarks: Vec<Remark>) -> (After, Vec<Remark>) {
        // `finish` below also shortens the text to what a model may get, which
        // is no limit for a program. So the text is taken here.
        let (blocks, cut) = match self.result.clone().blocks_for_hook() {
            Ok(sent) => (sent.blocks, sent.cut),
            Err(AddedTextTooLong { .. }) => return (After::TooLong, Vec::new()),
        };
        let finished = self.result.finish();
        let data = finished
            .result
            .structured_content
            .filter(|_| finished.data_checked)
            .map(Value::Object);
        if self.had_data
            && data.is_none()
            && !self.data_removed
            && let Some(too_large) = self.data_missing
        {
            remarks.push(Remark::TextOnly { too_large });
        }
        if let Some(cut) = &cut {
            remarks.push(Remark::Cut {
                given: self.whole.saturating_sub(cut.bytes_omitted),
                whole: self.whole,
            });
        }
        // A later provider may have replaced the text that an earlier one added
        // to, so only what the program gets is repeated.
        self.added
            .retain(|text| !text.is_empty() && blocks.iter().any(|block| block.contains(text)));
        remarks.extend(self.added.into_iter().map(|text| Remark::Added { text }));
        let after = match self.value {
            // All of the answer stood in the block, so all of it was seen.
            Some((value, block)) if cut.is_none() && blocks == [block.as_str()] => {
                After::Value(value)
            }
            _ if self.failed => After::Failed {
                code: self.code,
                message: blocks.join("\n"),
                detail: data,
            },
            _ => After::Value(data.unwrap_or_else(|| blocks.join("\n").into())),
        };
        (after, remarks)
    }
}

#[cfg(test)]
#[path = "step_hooks_tests.rs"]
mod tests;
