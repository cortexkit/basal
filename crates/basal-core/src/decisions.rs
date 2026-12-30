//! Operator decision cards: the two questions only the operator may
//! answer, asked on core's consent plane by basal itself. Only the
//! daemon-attested `reserved:callosum` is the operator, and nothing forwards
//! the operator's phone actions to basal's ops, so a card basal raises is how
//! the operator reaches them; since only callosum can answer a card, every
//! answer is attested by construction.
//!
//! - **Reconcile.** A run in `needs_reconcile` gets one card per unknown
//!   call: leave it (the default), it never ran (send it again), it ran
//!   (continue with a [`RECONCILED_AS_APPLIED`] rejection), or cancel the
//!   run. Without a decision, basal ends the run after a day.
//! - **Re-enable.** A flow the runtime disabled for sustained saturation
//!   gets one card per auto-disable episode: keep it disabled (the default)
//!   or re-enable it. The same kind of card can ask whether an agent may start
//!   an automation like one that a person removed
//!   ([`DecisionContext::ResumeRemoved`]). Approval resumes only the exact copy
//!   whose settings were shown, if it is still waiting.
//!
//! Every card is a row in `decision_cards` before core is asked to show
//! it: the row is the intent to raise. The raiser sends every open row
//! whose latest revision core has not accepted, under the core
//! deduplication key of its decision, so a crash anywhere between writing
//! the row and recording core's acceptance raises the same card again and
//! core shows it once. An answer is applied in one transaction with the
//! row's move out of `open`, through the same journaled path as the
//! operator's own op, with the elicitation id in the audit row; a second
//! delivery of the answer finds the row answered and changes nothing.
//!
//! A decision settled another way (`flow.reconcile`, the operator
//! enabling the flow, the run cancelled) leaves its card open in core until
//! it expires. Nothing raises it again, and an answer that arrives later
//! is recorded as stale and never applied.

use basal_host::consent::{REMOVED_BY_PERSON, automation_noun, visible_text};
use basal_host::core_consent::DECISION_EXPIRES_IN_MS;
use basal_host::{
    DecisionAnswer, DecisionCard, DecisionContext, DecisionKind, DecisionOption, DisabledReason,
    UnknownReason,
};
use jiff::tz::TimeZone;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Value, json};

use crate::agent_move::restored_use;
use crate::error::{CoreError, Result};
use crate::install;

use crate::reconcile;
use crate::runtime::Runtime;

pub(crate) mod resume;

pub use crate::reconcile::RECONCILED_AS_APPLIED;

/// The actor recorded in the audit for an answer to a card. Only the
/// daemon-attested operator (callosum) can answer a card on core's consent
/// plane, so every answer is the operator's; this is the label
/// `flow.reconcile` records for the operator too.
pub const OPERATOR_ACTOR: &str = "operator";

/// The unverified local caller identity stored as a flow owner for flows
/// installed by a plain local caller. Like the operator, it owns no agent.
/// Owner notices carry it as `{"kind":"local"}` so prefrontal can route
/// to the local owner without consulting install tables it no longer owns.
pub const LOCAL_AUTHOR: &str = "local:unverified";

/// Reconcile card option: leave the call unresolved (the default).
pub const LEAVE: &str = "leave";
/// Reconcile card option: the call never ran; send it again.
pub const NOT_APPLIED: &str = "not_applied";
/// Reconcile card option: the call ran; continue without its result.
pub const APPLIED: &str = "applied";
/// Reconcile card option: cancel the run.
pub const CANCEL: &str = "cancel";
/// Re-enable card option: keep the flow disabled (the default).
pub const KEEP: &str = "keep";
/// Re-enable card option: enable the flow again.
pub const REENABLE: &str = "reenable";
/// The member of a stored re-enable card, beside its context, that says which
/// words the card has. Approvals replaces an open card that is filed again with
/// other words under the same key, so each card keeps the words it was made with.
const REENABLE_WORDS: &str = "reenable_words";
/// The words of the cards that are made now. A card without the member is from
/// before it existed.
const CURRENT_REENABLE_WORDS: u64 = 2;
pub const CHECK_NOW: &str = "check_now";
pub const KEEP_DISABLED: &str = "keep_disabled";

/// The grant-loss card's no-answer line. The apps show it in place of their
/// "If you don't answer: <default>" line, so it is a whole sentence and uses
/// Basal's product name. It differs from the default because an expired card
/// keeps Automations checking; only "Keep disabled" stops it.
const GRANT_LOST_NO_ANSWER: &str =
    "If you don't answer, Automations keeps checking in the background and changes nothing.";

/// The reconcile card's no-answer line. "Nobody decides" takes in both a card
/// without an answer and its default, which leaves the call unresolved: the run
/// ends after the day either way.
const RECONCILE_NO_ANSWER: &str = "If nobody decides within a day, this run ends and the automation goes on. Its next run may do the same step again.";
/// The same line for a run of something that comes only once.
const RECONCILE_NO_ANSWER_ONCE: &str = "If nobody decides within a day, this run ends.";

fn no_answer(kind: DecisionKind, once: bool) -> Option<&'static str> {
    match kind {
        DecisionKind::GrantLost => Some(GRANT_LOST_NO_ANSWER),
        DecisionKind::Reconcile if once => Some(RECONCILE_NO_ANSWER_ONCE),
        DecisionKind::Reconcile => Some(RECONCILE_NO_ANSWER),
        DecisionKind::Reenable => None,
    }
}

fn option(id: &str, label: &str, decline: bool) -> DecisionOption {
    DecisionOption {
        id: id.to_owned(),
        label: label.to_owned(),
        decline,
    }
}

/// The options of a card, each action labelled as the decision itself (a
/// phone arms an action on its first tap and sends it on the second), and
/// the declining default last, the order core's test vectors use, so the
/// actions come first.
pub fn options(kind: DecisionKind) -> Vec<DecisionOption> {
    match kind {
        DecisionKind::GrantLost => vec![
            option(CHECK_NOW, "Check now", false),
            option(KEEP_DISABLED, "Keep disabled", true),
        ],
        DecisionKind::Reconcile => vec![
            option(NOT_APPLIED, "Send the call again", false),
            option(APPLIED, "Continue as applied", false),
            option(CANCEL, "Cancel the run", false),
            option(LEAVE, "Leave it unresolved", true),
        ],
        DecisionKind::Reenable => vec![
            option(REENABLE, "Re-enable the automation", false),
            option(KEEP, "Keep disabled", true),
        ],
    }
}

/// The options of the card about `context`. A card about a removed automation
/// has the ids of every other re-enable card, with labels that fit its question.
fn context_options(context: &DecisionContext) -> Vec<DecisionOption> {
    match context {
        DecisionContext::ResumeRemoved { .. } => vec![
            option(REENABLE, "Resume", false),
            option(KEEP, "Keep it off", true),
        ],
        DecisionContext::GrantLost { .. }
        | DecisionContext::Reconcile { .. }
        | DecisionContext::Reenable { .. } => options(context.kind()),
    }
}

/// The options of a stored re-enable card about a saturated limit, in the words
/// it was made with.
fn stored_reenable_options(card: &Value) -> std::result::Result<Vec<DecisionOption>, &'static str> {
    let mut options = options(DecisionKind::Reenable);
    match card.get(REENABLE_WORDS) {
        Some(words) if words.as_u64() == Some(CURRENT_REENABLE_WORDS) => {}
        Some(_) => return Err(REENABLE_WORDS),
        None => {
            for option in &mut options {
                if option.id == REENABLE {
                    option.label = "Re-enable the flow".into();
                }
            }
        }
    }
    Ok(options)
}

/// Core's deduplication key for the reconcile decision on one call.
pub fn reconcile_key(flow_id: &str, run_id: &str, position: u64) -> String {
    format!("flow_decision:reconcile:{flow_id}:{run_id}:{position}")
}

/// Core's deduplication key for the re-enable decision on one
/// auto-disable episode of a flow.
pub fn reenable_key(flow_id: &str, episode: u64) -> String {
    format!("flow_decision:reenable:{flow_id}:{episode}")
}

pub fn grant_lost_key(flow_id: &str, provider: &str, grant: &str) -> String {
    let identity = serde_json::to_vec(&(flow_id, provider, grant)).expect("string tuple");
    format!(
        "flow_decision:grant_lost:{}",
        blake3::hash(&identity).to_hex()
    )
}

/// Where a card stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CardState {
    Open,
    Applied,
    Declined,
    Expired,
    Stale,
}

impl CardState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Applied => "applied",
            Self::Declined => "declined",
            Self::Expired => "expired",
            Self::Stale => "stale",
        }
    }

    fn parse(text: &str) -> Result<Self> {
        Ok(match text {
            "open" => Self::Open,
            "applied" => Self::Applied,
            "declined" => Self::Declined,
            "expired" => Self::Expired,
            "stale" => Self::Stale,
            other => return Err(CoreError::Corrupt(format!("decision card state {other:?}"))),
        })
    }
}

/// One card as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionRecord {
    pub seq: i64,
    pub dedup_key: String,
    pub kind: DecisionKind,
    pub flow_id: String,
    pub version: u32,
    pub run_id: Option<String>,
    pub position: Option<u64>,
    pub call_key: Option<String>,
    /// Identifies the occurrence being decided, so a settled occurrence is
    /// not asked again. For reconciliation it is the unknown send attempt;
    /// for a re-enable card, the auto-disable episode; for grant loss, the
    /// durable loss revision.
    pub instance: u64,
    /// What the card is about, as stored: the typed context (see
    /// [`context_json`]), plus `args_digest` on a reconcile card and
    /// `reenable_words` on a re-enable card about a saturated limit.
    pub card: String,
    pub revision: u64,
    pub raised_revision: Option<u64>,
    pub elicitation_id: Option<String>,
    pub consent_path: Option<basal_host::DecisionPath>,
    /// Requirement fixed when this card first claims its consent provider.
    pub require_presence: bool,
    pub state: CardState,
    pub choice: Option<String>,
}

impl DecisionRecord {
    /// The card's typed context, as stored.
    pub fn context(&self) -> Result<DecisionContext> {
        let corrupt = |why: &str| CoreError::Corrupt(format!("decision card {}: {why}", self.seq));
        let v: Value = serde_json::from_str(&self.card).map_err(|e| corrupt(&e.to_string()))?;
        self.context_from_value(&v)
    }

    fn context_from_value(&self, v: &Value) -> Result<DecisionContext> {
        let corrupt = |why: &str| CoreError::Corrupt(format!("decision card {}: {why}", self.seq));
        let int = |name: &str| v[name].as_i64().ok_or_else(|| corrupt(name));
        let small = |name: &str| {
            v[name]
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| corrupt(name))
        };
        let text = |name: &str| {
            v[name]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| corrupt(name))
        };
        Ok(match self.kind {
            DecisionKind::GrantLost => DecisionContext::GrantLost {
                provider: text("provider")?,
                grant: text("grant")?,
                grant_label: text("grant_label")?,
                refused_at_ms: int("refused_at_ms")?,
            },
            DecisionKind::Reconcile => DecisionContext::Reconcile {
                run_id: text("run_id")?,
                run_admitted_at_ms: int("run_admitted_at_ms")?,
                step: v["step"].as_str().map(str::to_owned),
                call_key: text("call_key")?,
                op: text("op")?,
                attempts: small("attempts")?,
                unknown_reason: UnknownReason::parse(&text("unknown_reason")?)
                    .ok_or_else(|| corrupt("unknown_reason"))?,
            },
            DecisionKind::Reenable if v["disabled_reason"] == REMOVED_BY_PERSON => {
                let fields = v.as_object().ok_or_else(|| corrupt("not an object"))?;
                DecisionContext::resume_removed(fields).map_err(corrupt)?
            }
            DecisionKind::Reenable => DecisionContext::Reenable {
                disabled_at_ms: int("disabled_at_ms")?,
                disabled_reason: DisabledReason::parse(&text("disabled_reason")?)
                    .ok_or_else(|| corrupt("disabled_reason"))?,
                limit: small("limit")?,
                window_ms: v["window_ms"]
                    .as_u64()
                    .ok_or_else(|| corrupt("window_ms"))?,
                saturated_windows: small("saturated_windows")?,
            },
        })
    }

    /// Only a card about a saturated limit can undo a runtime stop.
    fn asks_about_saturation(&self) -> Result<bool> {
        Ok(self.kind == DecisionKind::Reenable
            && matches!(self.context()?, DecisionContext::Reenable { .. }))
    }

    /// The context that an answer to this card has to repeat, if any (see
    /// [`DecisionAnswer::grant_context`]).
    fn answered_context(&self) -> Result<Option<DecisionContext>> {
        Ok(match self.kind {
            DecisionKind::GrantLost => Some(self.context()?),
            DecisionKind::Reenable => match self.context() {
                Ok(context @ DecisionContext::ResumeRemoved { .. }) => Some(context),
                // `answer_on` closes an unreadable card whatever the answer
                // repeats, so this must not keep it open.
                Ok(_) | Err(CoreError::Corrupt(_)) => None,
                Err(error) => return Err(error),
            },
            DecisionKind::Reconcile => None,
        })
    }

    /// [`Self::to_card_for`] when no agent's name is known.
    pub fn to_card(
        &self,
        flow_name: &str,
        once: bool,
        zone: &TimeZone,
        module_name: impl Fn(&str) -> Option<String>,
    ) -> Result<DecisionCard> {
        self.to_card_for(flow_name, None, once, zone, module_name)
    }

    /// The card to raise on the consent plane: the typed context, and the
    /// title and prompt written from it. Core writes the card's facts from
    /// the context itself.
    /// `flow_name` is what the apps call the flow (see [`Runtime::shown_flow_name`]),
    /// and `once` says that its run came only once (see [`Runtime::decides_about_one_time_run`]).
    /// `agent_name` is what the apps call the agent of a card about a removed
    /// automation (see [`Runtime::decision_agent_name`]); without it the card shows
    /// the agent's id. Such a card doesn't use `flow_name`, which can hold the
    /// automation's note or the text it looks for.
    /// Times are shown in `zone`.
    pub fn to_card_for(
        &self,
        flow_name: &str,
        agent_name: Option<&str>,
        once: bool,
        zone: &TimeZone,
        module_name: impl Fn(&str) -> Option<String>,
    ) -> Result<DecisionCard> {
        let value: Value = serde_json::from_str(&self.card)
            .map_err(|e| CoreError::Corrupt(format!("decision card {}: {e}", self.seq)))?;
        let context = self.context_from_value(&value)?;
        let args_digest = value["args_digest"].as_str().map(str::to_owned);
        let options = match &context {
            DecisionContext::Reenable { .. } => stored_reenable_options(&value)
                .map_err(|why| CoreError::Corrupt(format!("decision card {}: {why}", self.seq)))?,
            DecisionContext::ResumeRemoved { .. }
            | DecisionContext::GrantLost { .. }
            | DecisionContext::Reconcile { .. } => context_options(&context),
        };
        Ok(DecisionCard {
            dedup_key: Some(self.dedup_key.clone()),
            flow_id: self.flow_id.clone(),
            version: self.version,
            title: match &context {
                DecisionContext::ResumeRemoved { template, .. } => resume_title(template),
                DecisionContext::GrantLost { .. }
                | DecisionContext::Reconcile { .. }
                | DecisionContext::Reenable { .. } => title(flow_name, self.kind),
            },
            prompt: prompt_for(flow_name, agent_name, &context, zone, module_name),
            no_answer: no_answer(self.kind, once).map(str::to_owned),
            options,
            context,
            args_digest,
            expires_in_ms: DECISION_EXPIRES_IN_MS,
            require_presence: self.require_presence,
            time_zone: zone.clone(),
        })
    }

    pub(crate) fn check_choice_presence(&self, answer: &DecisionAnswer) -> Result<()> {
        if self.require_presence
            && !answer.presence_verified
            && answer.choice.as_ref().is_some_and(|choice| {
                options(self.kind)
                    .iter()
                    .any(|o| &o.id == choice && !o.decline)
            })
        {
            return Err(CoreError::Invalid(
                "decision approval lacks verified presence".into(),
            ));
        }
        Ok(())
    }
}

/// A stored context: the typed fields of the card's body, as JSON. `step`
/// is stored only when known.
pub fn context_json(context: &DecisionContext) -> Value {
    match context {
        DecisionContext::GrantLost {
            provider,
            grant,
            grant_label,
            refused_at_ms,
        } => json!({
            "provider":provider,"grant":grant,"grant_label":grant_label,"refused_at_ms":refused_at_ms,
        }),
        DecisionContext::Reconcile {
            run_id,
            run_admitted_at_ms,
            step,
            call_key,
            op,
            attempts,
            unknown_reason,
        } => {
            let mut v = json!({
                "run_id": run_id,
                "run_admitted_at_ms": run_admitted_at_ms,
                "call_key": call_key,
                "op": op,
                "attempts": attempts,
                "unknown_reason": unknown_reason.as_str(),
            });
            if let Some(step) = step {
                v["step"] = json!(step);
            }
            v
        }
        DecisionContext::Reenable {
            disabled_at_ms,
            disabled_reason,
            limit,
            window_ms,
            saturated_windows,
        } => json!({
            "disabled_at_ms": disabled_at_ms,
            "disabled_reason": disabled_reason.as_str(),
            "limit": limit,
            "window_ms": window_ms,
            "saturated_windows": saturated_windows,
        }),
        DecisionContext::ResumeRemoved {
            disabled_at_ms,
            agent_id,
            template,
            incarnation,
            params,
            expires_at,
            code_hash,
        } => json!({
            "disabled_at_ms": disabled_at_ms,
            "disabled_reason": REMOVED_BY_PERSON,
            "agent_id": agent_id,
            "template": template,
            "incarnation": incarnation,
            "params": params,
            "expires_at": expires_at,
            "code_hash": code_hash,
        }),
    }
}

/// A time as the card shows it, in `zone`.
pub(crate) fn clock(ms: i64, zone: &TimeZone) -> String {
    basal_host::consent::card_time(ms, zone).unwrap_or_else(|| format!("{ms} ms"))
}

fn window(ms: u64) -> String {
    for (unit_ms, singular, plural) in [
        (60_000, "minute", "minutes"),
        (1_000, "second", "seconds"),
        (1, "millisecond", "milliseconds"),
    ] {
        if ms.is_multiple_of(unit_ms) {
            let count = ms / unit_ms;
            return if count == 1 {
                singular.to_owned()
            } else {
                format!("{count} {plural}")
            };
        }
    }
    unreachable!("every duration is a whole number of milliseconds")
}

/// What follows ", and then" in a reconcile prompt.
fn what_happened(reason: UnknownReason) -> &'static str {
    match reason {
        UnknownReason::BasalRestarted => "Automations restarted before the reply was saved",
        UnknownReason::ConnectionLost => "the connection closed before a reply came",
        UnknownReason::ReplyTimeout => "no reply came within the call's deadline",
        UnknownReason::ReplyUnreadable => "the reply that came could not be read",
        UnknownReason::RetriesExhausted => "every retry ended without a clear answer",
        UnknownReason::ProviderLostRun => "the provider lost track of the run it had accepted",
    }
}

/// The correctly inflected unit for the limit that was reached.
fn unit(reason: DisabledReason, limit: u32) -> &'static str {
    match (reason, limit) {
        (DisabledReason::RunLimitSaturated, 1) => "run",
        (DisabledReason::RunLimitSaturated, _) => "runs",
        (DisabledReason::DispatchLimitSaturated, 1) => "call",
        (DisabledReason::DispatchLimitSaturated, _) => "calls",
    }
}

/// A short title that names the decision and fits on an operator's phone.
fn title(flow_name: &str, kind: DecisionKind) -> String {
    const MAX_CHARS: usize = 80;
    let (prefix, suffix) = match kind {
        DecisionKind::Reconcile => ("A run of ", " may not have finished"),
        DecisionKind::Reenable => ("", " was disabled"),
        DecisionKind::GrantLost => ("", " lost a permission"),
    };
    let available = MAX_CHARS - prefix.chars().count() - suffix.chars().count();
    let flow_name = if flow_name.chars().count() <= available {
        flow_name.to_owned()
    } else {
        let mut shortened: String = flow_name.chars().take(available - 1).collect();
        shortened.push('…');
        shortened
    };
    format!("{prefix}{flow_name}{suffix}")
}

fn resume_title(template: &str) -> String {
    match automation_noun(template) {
        Some(noun) => format!("Start a {noun} again?"),
        None => "Start an automation again?".into(),
    }
}

/// The question about a removed automation. It holds no text from the new copy's
/// settings, because an agent wrote those; the card shows them as facts. It
/// doesn't say when the person removed the earlier one, because that isn't known,
/// nor that the settings are the same.
fn resume_prompt(template: &str, agent: &str) -> String {
    /// Keeps the whole question within 200 characters.
    const MAX_AGENT_CHARS: usize = 64;
    let removed = match automation_noun(template) {
        Some(noun) if noun.ends_with("watch") => "a watch for this target",
        Some("reminder") => "this reminder",
        _ => "this automation",
    };
    let mut agent = visible_text(agent);
    if agent.chars().count() > MAX_AGENT_CHARS {
        agent = agent.chars().take(MAX_AGENT_CHARS - 1).collect();
        agent.push('…');
    }
    format!("You removed {removed}. {agent} wants to start one with the settings below.")
}

/// The card's prompt as one plain paragraph. `module_name` resolves daemon
/// catalog display names; a missing name leaves the recorded routing id visible.
pub fn prompt(
    flow_name: &str,
    context: &DecisionContext,
    zone: &TimeZone,
    module_name: impl Fn(&str) -> Option<String>,
) -> String {
    prompt_for(flow_name, None, context, zone, module_name)
}

fn prompt_for(
    flow_name: &str,
    agent_name: Option<&str>,
    context: &DecisionContext,
    zone: &TimeZone,
    module_name: impl Fn(&str) -> Option<String>,
) -> String {
    match context {
        DecisionContext::ResumeRemoved {
            agent_id, template, ..
        } => resume_prompt(template, agent_name.unwrap_or(agent_id)),
        DecisionContext::GrantLost {
            provider,
            refused_at_ms,
            ..
        } => {
            let provider = module_name(provider).unwrap_or_else(|| provider.clone());
            format!(
                "{flow_name} stopped because {provider} refused one of its permissions at {}. Check now tries the permission again. Keep disabled stops checking.",
                clock(*refused_at_ms, zone)
            )
        }
        DecisionContext::Reconcile {
            run_admitted_at_ms,
            op,
            unknown_reason,
            ..
        } => {
            let call = match op.split_once('.') {
                Some((module, operation)) => {
                    let provider = module_name(module).unwrap_or_else(|| module.to_owned());
                    format!("{provider} ({operation})")
                }
                None => op.clone(),
            };
            format!(
                "{flow_name} sent a call to {call} at {}, and then {}. Automations can't tell whether it took effect.",
                clock(*run_admitted_at_ms, zone),
                what_happened(*unknown_reason)
            )
        }
        DecisionContext::Reenable {
            disabled_at_ms,
            disabled_reason,
            limit,
            window_ms,
            saturated_windows,
        } => {
            let limit_unit = unit(*disabled_reason, *limit);
            let repetition = if *saturated_windows == 1 {
                String::new()
            } else {
                format!(" {saturated_windows} times in a row")
            };
            format!(
                "Automations stopped {flow_name} at {} because it reached its limit of {limit} {limit_unit} per {}{repetition}.",
                clock(*disabled_at_ms, zone),
                window(*window_ms)
            )
        }
    }
}

const COLUMNS: &str = "seq, dedup_key, kind, flow_id, version, run_id, position, call_key, \
                       instance, card, revision, raised_revision, elicitation_id, state, choice, consent_path, require_presence";

fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Result<DecisionRecord>> {
    let seq: i64 = row.get(0)?;
    let dedup_key: String = row.get(1)?;
    let kind: String = row.get(2)?;
    let flow_id: String = row.get(3)?;
    let version: i64 = row.get(4)?;
    let run_id: Option<String> = row.get(5)?;
    let position: Option<i64> = row.get(6)?;
    let call_key: Option<String> = row.get(7)?;
    let instance: i64 = row.get(8)?;
    let card: String = row.get(9)?;
    let revision: i64 = row.get(10)?;
    let raised_revision: Option<i64> = row.get(11)?;
    let elicitation_id: Option<String> = row.get(12)?;
    let state: String = row.get(13)?;
    let choice: Option<String> = row.get(14)?;
    let path: Option<String> = row.get(15)?;
    let require_presence = row.get(16)?;
    let unsigned = |v: i64, what: &str| crate::model::to_u64(v, what);
    Ok((|| {
        Ok(DecisionRecord {
            seq,
            dedup_key,
            kind: DecisionKind::parse(&kind)
                .ok_or_else(|| CoreError::Corrupt(format!("decision kind {kind:?}")))?,
            flow_id,
            version: u32::try_from(version)
                .map_err(|_| CoreError::Corrupt(format!("decision version {version}")))?,
            run_id,
            position: position.map(|p| unsigned(p, "position")).transpose()?,
            call_key,
            instance: unsigned(instance, "instance")?,
            card,
            revision: unsigned(revision, "revision")?,
            raised_revision: raised_revision
                .map(|r| unsigned(r, "raised revision"))
                .transpose()?,
            elicitation_id,
            consent_path: path
                .map(|p| {
                    basal_host::DecisionPath::from_key(&p)
                        .ok_or_else(|| CoreError::Corrupt(format!("decision path {p:?}")))
                })
                .transpose()?,
            state: CardState::parse(&state)?,
            choice,
            require_presence,
        })
    })())
}

fn select(
    conn: &Connection,
    filter: &str,
    args: impl rusqlite::Params,
) -> Result<Vec<DecisionRecord>> {
    let mut stmt = conn.prepare(&format!("SELECT {COLUMNS} FROM decision_cards {filter}"))?;
    let rows = stmt
        .query_map(args, from_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter().collect()
}

fn first(
    conn: &Connection,
    filter: &str,
    args: impl rusqlite::Params,
) -> Result<Option<DecisionRecord>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {COLUMNS} FROM decision_cards {filter} LIMIT 1"
    ))?;
    stmt.query_row(args, from_row).optional()?.transpose()
}

/// Every card, oldest first.
pub fn all(conn: &Connection) -> Result<Vec<DecisionRecord>> {
    select(conn, "ORDER BY seq", [])
}

/// The cards that still wait for an answer, oldest first. Answered ones are
/// kept for weeks, so this is the read for whoever asks again and again.
pub(crate) fn open_cards(conn: &Connection) -> Result<Vec<DecisionRecord>> {
    select(conn, "WHERE state='open' ORDER BY seq", [])
}

/// Writes the re-enable card intent for a flow the runtime has just
/// disabled, in the transaction that disabled it, so the rule's numbers as
/// they were when it tripped are kept with the disable. Each auto-disable
/// is a new episode with its own card.
pub fn record_auto_disable(
    tx: &Transaction,
    flow_id: &str,
    rule: &DecisionContext,
    now_ms: i64,
) -> Result<()> {
    if !matches!(rule, DecisionContext::Reenable { .. }) {
        return Err(CoreError::Invalid(
            "an auto-disable records a re-enable context".into(),
        ));
    }
    if crate::restore_at_rest::home_wait::blocks_execution(tx, flow_id)? {
        return Ok(());
    }
    let episode: i64 = tx.query_row(
        "SELECT COALESCE(MAX(instance), 0) + 1 FROM decision_cards \
         WHERE kind = 'reenable' AND flow_id = ?1",
        [flow_id],
        |r| r.get(0),
    )?;
    let version: i64 = tx.query_row(
        "SELECT COALESCE((SELECT approved_version FROM flows WHERE flow_id = ?1), \
         (SELECT MAX(version) FROM installs WHERE flow_id = ?1), 0)",
        [flow_id],
        |r| r.get(0),
    )?;
    let episode_u = crate::model::to_u64(episode, "episode")?;
    let mut card = context_json(rule);
    card[REENABLE_WORDS] = json!(CURRENT_REENABLE_WORDS);
    tx.execute(
        "INSERT INTO decision_cards (dedup_key, kind, flow_id, version, instance, card, state, \
         created_at) VALUES (?1, 'reenable', ?2, ?3, ?4, ?5, 'open', ?6)",
        params![
            reenable_key(flow_id, episode_u),
            flow_id,
            version,
            episode,
            card.to_string(),
            now_ms
        ],
    )?;
    Ok(())
}

/// Whether the decision a card asks for is still waiting for the operator:
/// for a reconcile card, its run is in `needs_reconcile` and this send of
/// the call is still unknown; for a re-enable card, the flow is still
/// disabled by the runtime in this card's episode or waiting for the person
/// to resume this exact copy.
pub(crate) fn stands_at(conn: &Connection, card: &DecisionRecord, now: i64) -> Result<bool> {
    if card.kind == DecisionKind::Reenable
        && matches!(card.context()?, DecisionContext::ResumeRemoved { .. })
    {
        return resume::stands(conn, card, now);
    }
    match (card.kind, &card.run_id, card.position) {
        (DecisionKind::GrantLost, _, None) => {
            let DecisionContext::GrantLost {
                provider, grant, ..
            } = card.context()?
            else {
                unreachable!()
            };
            let loss = crate::grant_loss::losses(conn, Some(&card.flow_id))?
                .into_iter()
                .find(|loss| loss.provider == provider && loss.grant == grant);
            match loss {
                Some(loss) => Ok(loss.echoable
                    && loss.state == "polling"
                    && u64::try_from(loss.revision).ok() == Some(card.instance)
                    && crate::grant_loss::eligible(conn, &loss)?),
                None => Ok(false),
            }
        }
        (DecisionKind::Reconcile, Some(_), Some(_)) => Err(CoreError::Invalid(
            "reconciliation requires the recovered run registry".into(),
        )),
        (DecisionKind::Reenable, None, None) => {
            if !card.asks_about_saturation()? {
                return Ok(false);
            }
            let disabled_by_runtime: bool = conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM flows WHERE flow_id = ?1 AND state = 'disabled' \
                 AND disabled_by = ?2)",
                params![card.flow_id, install::RUNTIME_ACTOR],
                |r| r.get(0),
            )?;
            let latest: i64 = conn.query_row(
                "SELECT COALESCE(MAX(instance), 0) FROM decision_cards \
                 WHERE kind = 'reenable' AND flow_id = ?1",
                [&card.flow_id],
                |r| r.get(0),
            )?;
            Ok(disabled_by_runtime && u64::try_from(latest).ok() == Some(card.instance))
        }
        _ => Err(CoreError::Corrupt(format!(
            "decision card {} names the wrong subject for its kind",
            card.seq
        ))),
    }
}

/// Records that core accepted `revision` of a card under `elicitation_id`.
/// An older in-flight acceptance cannot replace a newer card identity.
pub fn mark_raised(tx: &Transaction, seq: i64, revision: u64, elicitation_id: &str) -> Result<()> {
    let revision =
        i64::try_from(revision).map_err(|_| CoreError::Invalid(format!("revision {revision}")))?;
    tx.execute("INSERT OR IGNORE INTO decision_superseded_ids SELECT seq,elicitation_id FROM decision_cards WHERE seq=?1 AND elicitation_id IS NOT NULL AND elicitation_id!=?3 AND COALESCE(raised_revision,0)<=?2", params![seq,revision,elicitation_id])?;
    tx.execute("INSERT OR IGNORE INTO decision_superseded_ids SELECT seq,?3 FROM decision_cards WHERE seq=?1 AND elicitation_id!=?3 AND raised_revision>?2", params![seq,revision,elicitation_id])?;
    tx.execute(
        "UPDATE decision_cards SET elicitation_id = CASE WHEN COALESCE(raised_revision,0) <= ?2 THEN ?3 ELSE elicitation_id END, \
         raised_revision = MAX(COALESCE(raised_revision, 0), ?2) WHERE seq = ?1",
        params![seq, revision, elicitation_id],
    )?;
    tx.execute("INSERT OR IGNORE INTO decision_withdrawals SELECT consent_path, ?2 FROM decision_cards WHERE seq=?1 AND state='stale' AND consent_path IS NOT NULL", params![seq,elicitation_id])?;
    Ok(())
}

/// What applying an answer did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answered {
    /// The card moved to this state now.
    Now(CardState),
    /// The card had been answered before; nothing changed.
    AlreadyAnswered(CardState),
    /// The answer came from an earlier card under the same key that core
    /// has since replaced; the open card stands and nothing changed.
    Superseded,
    /// No card matches the answer; nothing changed.
    NoSuchCard,
}

/// Find the card on the answering provider's path. If basal lost the acceptance
/// reply and has no id, the echoed dedup key or the decision body's flow, run
/// and call identity recover the durable intent without crossing providers.
pub(crate) fn find(
    conn: &Connection,
    path: &basal_host::DecisionPath,
    answer: &DecisionAnswer,
) -> Result<Option<DecisionRecord>> {
    let path = path.key();
    if let Some(card) = first(
        conn,
        "WHERE elicitation_id = ?1 AND consent_path = ?2 ORDER BY seq DESC",
        params![answer.elicitation_id, path],
    )? {
        return Ok(Some(card));
    }
    if let Some(key) = &answer.dedup_key
        && let Some(card) = first(
            conn,
            "WHERE dedup_key = ?1 AND consent_path = ?2 ORDER BY state = 'open' DESC, seq DESC",
            params![key, path],
        )?
    {
        return Ok(Some(card));
    }
    match answer.decision {
        DecisionKind::GrantLost => {
            let Some(DecisionContext::GrantLost {
                provider, grant, ..
            }) = &answer.grant_context
            else {
                return Ok(None);
            };
            first(
                conn,
                "WHERE kind='grant_lost' AND dedup_key=?1 AND consent_path = ?2 ORDER BY state='open' DESC,seq DESC",
                params![grant_lost_key(&answer.flow_id, provider, grant), path],
            )
        }
        DecisionKind::Reconcile => first(
            conn,
            "WHERE kind = 'reconcile' AND flow_id = ?1 AND run_id = ?2 AND call_key = ?3 \
             AND consent_path = ?4 ORDER BY state = 'open' DESC, seq DESC",
            params![answer.flow_id, answer.run_id, answer.call_key, path],
        ),
        DecisionKind::Reenable => first(
            conn,
            "WHERE kind = 'reenable' AND flow_id = ?1 AND consent_path = ?2 ORDER BY instance DESC",
            params![answer.flow_id, path],
        ),
    }
}

/// Applies an answer from the provider on `path`, in `tx`. Returns what
/// happened and, when the answer made a run runnable, that run.
pub fn answer_on(
    tx: &Transaction,
    path: &basal_host::DecisionPath,
    answer: &DecisionAnswer,
    now_ms: i64,
) -> Result<(Answered, Option<String>)> {
    let Some(card) = find(tx, path, answer)? else {
        return Ok((Answered::NoSuchCard, None));
    };
    if card.kind != answer.decision || card.flow_id != answer.flow_id {
        return Ok((Answered::NoSuchCard, None));
    }
    if card.state != CardState::Open {
        return Ok((Answered::AlreadyAnswered(card.state), None));
    }
    if card.kind == DecisionKind::GrantLost
        && answer.grant_context.as_ref() != Some(&card.context()?)
    {
        return Ok((Answered::Superseded, None));
    }
    let audit = |action: &str, detail: &str| {
        reconcile::audit_answer(
            tx,
            OPERATOR_ACTOR,
            action,
            card.run_id.as_deref(),
            card.position,
            detail,
            Some(&answer.elicitation_id),
        )
    };
    let replaced_id = card
        .elicitation_id
        .as_deref()
        .is_some_and(|id| id != answer.elicitation_id);
    if replaced_id {
        let known_superseded: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM decision_superseded_ids WHERE card_seq=?1 AND elicitation_id=?2)", params![card.seq,answer.elicitation_id], |r| r.get(0))?;
        // Cingulate replaces a pending card when its grant-loss body changes.
        // A lost replacement reply can leave the previous id here. The answer
        // must match the latest stored grant context while its revision is still
        // unaccepted on that provider, and not reuse a known superseded id.
        let replacement = card.kind == DecisionKind::GrantLost
            && card.raised_revision.is_some_and(|r| r < card.revision)
            && !known_superseded;
        if !replacement {
            audit("decision.superseded", &card.dedup_key)?;
            return Ok((Answered::Superseded, None));
        }
    }
    let options = options(card.kind);
    let declined = options
        .iter()
        .find(|o| o.decline)
        .map(|o| o.id.as_str())
        .unwrap_or_default();
    let woke = None;
    let settle = |state: CardState| {
        tx.execute(
            "UPDATE decision_cards SET state = ?2, choice = ?3, answered_at = ?4, \
             elicitation_id = ?5 WHERE seq = ?1 AND state = 'open'",
            params![
                card.seq,
                state.as_str(),
                answer.choice,
                now_ms,
                answer.elicitation_id
            ],
        )
    };
    let resume_agent = if card.kind == DecisionKind::Reenable {
        let context = match card.context() {
            Ok(context) => context,
            // Nobody can tell what this card asked, so no answer to it changes the
            // flow. An error would hold back the provider's other answers.
            Err(CoreError::Corrupt(_)) => {
                audit("decision.unreadable", &card.dedup_key)?;
                settle(CardState::Stale)?;
                return Ok((Answered::Now(CardState::Stale), woke));
            }
            Err(error) => return Err(error),
        };
        // An answer about a removed automation settles only the card with exactly
        // the same context, and that card takes no other answer. Otherwise an
        // approval without a known id could reach the flow's card about a
        // saturated limit and enable the flow.
        let is_resume = |c: &DecisionContext| matches!(c, DecisionContext::ResumeRemoved { .. });
        if (is_resume(&context) || answer.grant_context.as_ref().is_some_and(is_resume))
            && (card.version != answer.version
                || answer.grant_context.as_ref() != Some(&context)
                || !resume::identifies(&card, answer))
        {
            return Ok((Answered::Superseded, None));
        }
        match context {
            DecisionContext::ResumeRemoved { agent_id, .. } => Some(agent_id),
            _ => None,
        }
    } else {
        None
    };
    let settle_answer = |state: CardState| -> Result<()> {
        if settle(state)? == 1 {
            crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            if let Some(agent) = resume_agent.as_deref() {
                restored_use::mark_owners_in_tx(tx, Some(agent), None)?;
            } else {
                restored_use::mark_flow_used_in_tx(tx, &card.flow_id)?;
            }
        }
        Ok(())
    };
    card.check_choice_presence(answer)?;
    let positive = matches!(
        (card.kind, answer.choice.as_deref()),
        (DecisionKind::Reenable, Some(REENABLE)) | (DecisionKind::GrantLost, Some(CHECK_NOW))
    );
    // A standing card can predate a departure. Treat an answer that would
    // switch its flow on as unmatched until the owner's home is confirmed.
    // A home wait still leaves genuinely obsolete cards to the stale path.
    if positive
        && (crate::agent_move::residence::flow_held(tx, &card.flow_id)?
            || (crate::restore_at_rest::home_wait::blocks_execution(tx, &card.flow_id)?
                && stands_at(tx, &card, now_ms)?))
    {
        return Ok((Answered::NoSuchCard, None));
    }
    if replaced_id {
        mark_raised(tx, card.seq, card.revision, &answer.elicitation_id)?;
    }
    let state = match answer.choice.as_deref() {
        None => {
            audit("decision.expired", &card.dedup_key)?;
            CardState::Expired
        }
        Some(_) if card.kind == DecisionKind::GrantLost && !stands_at(tx, &card, now_ms)? => {
            audit("decision.stale", &card.dedup_key)?;
            CardState::Stale
        }
        Some(KEEP_DISABLED) if card.kind == DecisionKind::GrantLost => {
            let DecisionContext::GrantLost {
                provider, grant, ..
            } = card.context()?
            else {
                unreachable!()
            };
            settle_answer(CardState::Declined)?;
            crate::grant_loss::stop_polling(tx, &card.flow_id, &provider, &grant)?;
            // Record that the operator switched the flow off. An update, an
            // ensure and a move all keep that. The record of the lost
            // permission isn't enough, because it stays on this computer and
            // ends with the version.
            install::disable(
                tx,
                &card.flow_id,
                &install::Actor::Operator("operator".into()),
                "grant_lost",
                now_ms,
            )
            .map_err(|e| match e {
                install::InstallError::Store(e) => e,
                other => CoreError::Invalid(other.to_string()),
            })?;
            audit("grant.keep_disabled", &card.dedup_key)?;
            CardState::Declined
        }
        Some(choice) if choice == declined => {
            audit("decision.declined", &card.dedup_key)?;
            // A late decline still closes the card, but it no longer decides
            // anything about the automation if the question is stale.
            if card.kind == DecisionKind::Reenable && stands_at(tx, &card, now_ms)? {
                settle_answer(CardState::Declined)?;
            }
            CardState::Declined
        }
        Some(choice) if !options.iter().any(|o| o.id == choice) => {
            return Err(CoreError::Invalid(format!(
                "decision card {} has no option {choice:?}",
                card.dedup_key
            )));
        }
        Some(REENABLE)
            if matches!(
                answer.grant_context,
                Some(DecisionContext::ResumeRemoved { .. })
            ) =>
        {
            if !resume::stands(tx, &card, now_ms)? {
                audit("decision.stale", &card.dedup_key)?;
                CardState::Stale
            } else {
                // Manual Resume also withdraws outstanding questions. Record
                // this answer first so it isn't withdrawn as stale by itself.
                settle_answer(CardState::Applied)?;
                install::enable_as(
                    tx,
                    &card.flow_id,
                    &install::Actor::Operator(OPERATOR_ACTOR.into()),
                    now_ms,
                )
                .map_err(|e| match e {
                    install::InstallError::Store(e) => e,
                    other => CoreError::Invalid(other.to_string()),
                })?;
                audit("flow.resume", &card.flow_id)?;
                CardState::Applied
            }
        }
        Some(_) if !stands_at(tx, &card, now_ms)? => {
            audit("decision.stale", &card.dedup_key)?;
            CardState::Stale
        }
        Some(_) => {
            match (card.kind, &card.run_id, card.position) {
                (DecisionKind::GrantLost, _, None) => {
                    let DecisionContext::GrantLost {
                        provider, grant, ..
                    } = card.context()?
                    else {
                        unreachable!()
                    };
                    settle_answer(CardState::Applied)?;
                    crate::grant_loss::check_now(tx, &card.flow_id, &provider, &grant, now_ms)?;
                    audit("grant.check_now", &card.dedup_key)?;
                }
                (DecisionKind::Reconcile, Some(_), Some(_)) => {
                    return Err(CoreError::Invalid(
                        "reconciliation requires the recovered run registry".into(),
                    ));
                }
                _ => {
                    // Only a card about a saturated limit may enable a flow here,
                    // whatever other cards stand.
                    if !card.asks_about_saturation()? {
                        return Err(CoreError::Invalid(format!(
                            "decision card {} can't enable a flow",
                            card.dedup_key
                        )));
                    }
                    // Enabling closes the flow's open re-enable card as stale.
                    // This one was answered, so record that first.
                    settle_answer(CardState::Applied)?;
                    install::enable(tx, &card.flow_id, now_ms).map_err(|e| match e {
                        install::InstallError::Store(e) => e,
                        other => CoreError::Invalid(other.to_string()),
                    })?;
                    audit("flow.reenable", &card.flow_id)?;
                }
            }
            CardState::Applied
        }
    };
    settle(state)?;
    Ok((Answered::Now(state), woke))
}

impl Runtime {
    pub fn decision_paths(&self) -> Result<Vec<basal_host::DecisionPath>> {
        self.store().read(|c| {
            let mut paths = Vec::new();
            let keys = c.prepare("SELECT consent_path FROM decision_cards WHERE consent_path IS NOT NULL
               UNION SELECT consent_path FROM decision_answer_cursors UNION SELECT consent_path FROM decision_withdrawals
               UNION SELECT 'consent:' || provider FROM install_cards WHERE provider IS NOT NULL
                UNION SELECT 'consent:' || provider FROM package_cards WHERE provider IS NOT NULL
                UNION SELECT 'consent:' || provider FROM catalog_copy_cards WHERE provider IS NOT NULL")?
                .query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            for key in keys {
                let path = basal_host::DecisionPath::from_key(&key)
                    .ok_or_else(|| CoreError::Corrupt(format!("decision path {key:?}")))?;
                if !paths.contains(&path) { paths.push(path); }
            }
            Ok(paths)
        })
    }

    pub fn has_open_cards_on(&self, path: &basal_host::DecisionPath) -> Result<bool> {
        let basal_host::DecisionPath::Consent(provider) = path;
        self.store().read(|c| {
            Ok(c.query_row(
            "SELECT EXISTS(SELECT 1 FROM decision_cards WHERE state='open' AND consent_path=?1)
              OR EXISTS(SELECT 1 FROM decision_answer_cursors WHERE consent_path=?1 AND ack_pending=1)
              OR EXISTS(SELECT 1 FROM install_cards c JOIN installs v USING(flow_id,version)
                  WHERE c.state='pending' AND c.provider=?2 AND v.revoked_at IS NULL AND v.state='validated'
                    AND c.disposition IS NOT ?3
                    AND (c.sending=1 OR c.send_result IN ('filed','unknown')))
               OR EXISTS(SELECT 1 FROM package_cards c JOIN package_approvals v USING(package,version)
                   WHERE c.state='pending' AND c.provider=?2 AND v.state='pending'
                    AND (c.sending=1 OR c.send_result IN ('filed','unknown')))
                OR EXISTS(SELECT 1 FROM catalog_copy_cards c WHERE c.provider=?2 AND c.state IN ('pending','superseded')
                     AND (c.state<>'pending' OR c.disposition IS NOT ?3)
                    AND (c.sending=1 OR c.send_result IN ('filed','unknown')))",
             params![path.key(),provider,crate::secret_install_wait::WAITING], |r| r.get(0),
        )?)
        })
    }

    /// Claim an endpoint before sending. A competing raise or a retry sees the
    /// original provider and presence requirement, so a lost reply cannot
    /// change the approval conditions or produce cards on two providers.
    pub fn select_decision_path(
        &self,
        seq: i64,
        path: &basal_host::DecisionPath,
        require_presence: bool,
    ) -> Result<(basal_host::DecisionPath, bool)> {
        self.store().write(|tx| {
            tx.execute(
                "UPDATE decision_cards SET consent_path=?2,require_presence=?3 WHERE seq=?1 AND consent_path IS NULL",
                params![seq, path.key(), require_presence],
            )?;
            let (key, require_presence): (String, bool) = tx.query_row(
                "SELECT consent_path,require_presence FROM decision_cards WHERE seq=?1",
                [seq],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            basal_host::DecisionPath::from_key(&key)
                .map(|path| (path, require_presence))
                .ok_or_else(|| CoreError::Corrupt(format!("decision path {key:?}")))
        })
    }

    pub fn decision_answer_cursor(&self, path: &basal_host::DecisionPath) -> Result<i64> {
        self.store().read(|c| {
            Ok(c.query_row(
                "SELECT cursor FROM decision_answer_cursors WHERE consent_path=?1",
                [path.key()],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0))
        })
    }

    pub fn save_decision_answer_cursor(
        &self,
        path: &basal_host::DecisionPath,
        cursor: i64,
    ) -> Result<()> {
        self.save_decision_answer_page(path, cursor, None)
    }

    pub fn save_decision_answer_page(
        &self,
        path: &basal_host::DecisionPath,
        cursor: i64,
        finding: Option<&str>,
    ) -> Result<()> {
        let now = self.config().clock.now_ms();
        self.store().write(|tx| {
            tx.execute("INSERT INTO decision_answer_cursors(consent_path,cursor,ack_pending,answer_error,answer_error_at)
              VALUES (?1,?2,1,?3,CASE WHEN ?3 IS NOT NULL THEN ?4 END)
              ON CONFLICT(consent_path) DO UPDATE SET cursor=excluded.cursor,ack_pending=1,
                answer_error=COALESCE(excluded.answer_error,answer_error),
                answer_error_at=COALESCE(excluded.answer_error_at,answer_error_at)
              WHERE excluded.cursor>decision_answer_cursors.cursor", params![path.key(), cursor, finding, now])?;
            Ok(())
        })
    }

    /// Read the provider's answers from the start again, because its store went
    /// back behind `from`. This is the only write that lowers the position. It
    /// replaces only the position the read began with. Returns whether it did.
    /// Then the provider may lack cards that were filed since its older copy was
    /// made, so the same write marks its open cards to be sent again.
    pub fn restart_decision_answers(
        &self,
        path: &basal_host::DecisionPath,
        from: i64,
    ) -> Result<bool> {
        let basal_host::DecisionPath::Consent(provider) = path;
        self.store().write(|tx| {
            let restarted = tx.execute(
                "UPDATE decision_answer_cursors SET cursor=0,ack_pending=0
                 WHERE consent_path=?1 AND cursor=?2",
                params![path.key(), from],
            )? == 1;
            if restarted {
                crate::cards::ask_again_after_restore(tx, Some(provider.as_str()), None)?;
            }
            Ok(restarted)
        })
    }

    /// The ids at the provider of `path` of the cards that it has confirmed and
    /// that are still open here. A card that waits only for keys isn't among them.
    pub fn confirmed_cards_on(&self, path: &basal_host::DecisionPath) -> Result<Vec<String>> {
        let basal_host::DecisionPath::Consent(provider) = path;
        self.store()
            .read(|conn| crate::cards::confirmed(conn, provider))
    }

    /// Mark the cards with these `ids` to be sent again, because the provider of
    /// `path` doesn't have them any more. A card that has been settled or sent
    /// anew since the provider was asked stays as it is.
    pub fn ask_again_for_gone_cards(
        &self,
        path: &basal_host::DecisionPath,
        ids: &[String],
    ) -> Result<()> {
        let basal_host::DecisionPath::Consent(provider) = path;
        self.store().write(|tx| {
            for id in ids {
                crate::cards::ask_again_after_restore(
                    tx,
                    Some(provider.as_str()),
                    Some(id.as_str()),
                )?;
            }
            Ok(())
        })?;
        self.shared.signal.bump();
        Ok(())
    }

    /// Wake the engine for the decision cards that waited until a provider's
    /// answers had been read (see [`basal_host::Consent::answers_read`]).
    pub fn decision_answers_read(&self) {
        self.shared.signal.bump();
    }

    pub fn decision_ack_pending(&self, path: &basal_host::DecisionPath) -> Result<bool> {
        self.store().read(|conn| Ok(conn.query_row("SELECT EXISTS(SELECT 1 FROM decision_answer_cursors WHERE consent_path=?1 AND ack_pending=1)", [path.key()], |row| row.get(0))?))
    }

    pub fn decision_answer_acked(
        &self,
        path: &basal_host::DecisionPath,
        cursor: i64,
    ) -> Result<()> {
        self.store().write(|tx| {
            tx.execute("UPDATE decision_answer_cursors SET ack_pending=0 WHERE consent_path=?1 AND cursor=?2", params![path.key(),cursor])?;
            Ok(())
        })
    }

    pub fn expire_decision_on(&self, path: &basal_host::DecisionPath, id: &str) -> Result<bool> {
        let now = self.config().clock.now_ms();
        if let Some(hosts) = &self.shared.staged_hosts {
            let card = self.store().read(|c| {
                first(
                    c,
                    "WHERE elicitation_id=?1 AND consent_path=?2 ORDER BY seq DESC",
                    params![id, path.key()],
                )
            })?;
            if let Some(card) = card {
                let answer = DecisionAnswer {
                    elicitation_id: id.into(),
                    choice: None,
                    presence_verified: false,
                    dedup_key: Some(card.dedup_key.clone()),
                    flow_id: card.flow_id.clone(),
                    version: card.version,
                    decision: card.kind,
                    run_id: card.run_id.clone(),
                    call_key: card.call_key.clone(),
                    grant_context: card.answered_context()?,
                };
                let (answered, _) = hosts.answer_decision(path, &answer, now)?;
                if matches!(answered, Answered::Now(_)) {
                    // The run's own time to end depends on the settled card.
                    self.shared.signal.bump();
                }
                return Ok(true);
            }
            return Ok(false);
        }
        self.store().write(|tx| {
            let Some(card) = first(
                tx,
                "WHERE elicitation_id=?1 AND consent_path=?2 ORDER BY seq DESC",
                params![id, path.key()],
            )?
            else {
                return Ok(false);
            };
            let answer = DecisionAnswer {
                elicitation_id: id.into(),
                choice: None,
                presence_verified: false,
                dedup_key: Some(card.dedup_key.clone()),
                flow_id: card.flow_id.clone(),
                version: card.version,
                decision: card.kind,
                run_id: card.run_id.clone(),
                call_key: card.call_key.clone(),
                grant_context: card.answered_context()?,
            };
            answer_on(tx, path, &answer, now)?;
            Ok(true)
        })
    }

    pub fn decision_withdrawals_on(&self) -> Result<Vec<(basal_host::DecisionPath, String)>> {
        self.store().read(|c| {
            let rows = c.prepare("SELECT consent_path,elicitation_id FROM decision_withdrawals ORDER BY consent_path,elicitation_id")?
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
            rows.into_iter().map(|(key, id)| Ok((basal_host::DecisionPath::from_key(&key)
                .ok_or_else(|| CoreError::Corrupt(format!("decision path {key:?}")))?, id))).collect()
        })
    }

    pub fn decision_withdrawn_on(&self, path: &basal_host::DecisionPath, id: &str) -> Result<()> {
        self.store().write(|tx| {
            tx.execute(
                "DELETE FROM decision_withdrawals WHERE consent_path=?1 AND elicitation_id=?2",
                params![path.key(), id],
            )?;
            Ok(())
        })
    }

    /// Returns current registry-backed decision cards after durable refresh.
    pub fn decisions_due(&self) -> Result<Vec<DecisionRecord>> {
        self.shared
            .staged_hosts
            .as_ref()
            .expect("recovered run registry")
            .decisions_due(self.config().clock.now_ms())
    }

    /// What a card calls a flow: the name the apps show for it, with its
    /// owner's name where the name has a place for it, and with its times in
    /// `zone`. Falls back to the flow's id. The owner's name is read from another
    /// module, so don't call this under the store's writer lock.
    pub fn shown_flow_name(&self, flow_id: &str, zone: &TimeZone) -> Result<String> {
        let owner: Option<String> = self.store().read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT owner FROM flows WHERE flow_id=?1",
                    [flow_id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten())
        })?;
        let agent = owner.and_then(|owner| self.shown_agent_name(&owner));
        let name = self
            .store()
            .read(|conn| crate::display::stored_name_in(conn, flow_id, agent.as_deref(), zone))?;
        Ok(name.unwrap_or_else(|| flow_id.to_owned()))
    }

    /// What the apps call the agent whose removed automation `card` asks about.
    /// `None` for every other card, and for an agent that can't be looked up. The
    /// name is read from another module, so don't call this under the store's
    /// writer lock.
    pub fn decision_agent_name(&self, card: &DecisionRecord) -> Option<String> {
        match card.context() {
            Ok(DecisionContext::ResumeRemoved { agent_id, .. }) => self.shown_agent_name(&agent_id),
            _ => None,
        }
    }

    /// Whether `card` asks about a run of something that comes only once, such as
    /// a reminder, so that no next run follows it.
    pub fn decides_about_one_time_run(&self, card: &DecisionRecord) -> Result<bool> {
        let (DecisionKind::Reconcile, Some(run)) = (card.kind, card.run_id.as_deref()) else {
            return Ok(false);
        };
        self.store()
            .read(|conn| crate::owner_notice::comes_once(conn, run, &card.flow_id))
    }

    /// What the names of `agent`'s flows call it. A registry that can't be read
    /// costs a name this part only. It belongs to another module, so don't call
    /// this under the store's writer lock.
    pub(crate) fn shown_agent_name(&self, agent: &str) -> Option<String> {
        let profile = self.catalog().agent_profile(agent).ok().flatten();
        crate::display::agent_name(agent, profile)
    }

    /// Records that core accepted a card's revision.
    pub fn decision_raised(&self, seq: i64, revision: u64, elicitation_id: &str) -> Result<()> {
        self.store()
            .write(|tx| mark_raised(tx, seq, revision, elicitation_id))
    }

    /// Applies an answer from the provider on `path` to a decision card. A
    /// store error leaves the card open, so the provider can deliver the
    /// answer again.
    pub fn answer_decision_on(
        &self,
        path: &basal_host::DecisionPath,
        decision: &DecisionAnswer,
    ) -> Result<Answered> {
        let now = self.config().clock.now_ms();
        if decision.decision == DecisionKind::Reenable
            && matches!(
                decision.grant_context,
                Some(DecisionContext::ResumeRemoved { .. })
            )
        {
            return self.answer_resume(path, decision, now);
        }
        let (answered, woke) = self
            .shared
            .staged_hosts
            .as_ref()
            .expect("recovered run registry")
            .answer_decision(path, decision, now)?;
        self.shared.signal.bump();
        if let Some(run_id) = woke {
            self.wake(&run_id);
        }
        Ok(answered)
    }

    /// Every decision card, oldest first.
    pub fn decision_cards(&self) -> Result<Vec<DecisionRecord>> {
        self.store().read(all)
    }
}

/// Record the grant-loss card in the same transaction as the refusal and
/// disable. Core deduplicates (flow_id, provider, grant); the opaque grant
/// is preserved in the body even though the local lookup key is hashed.
pub(crate) fn record_grant_loss(
    tx: &Transaction,
    loss: &crate::grant_loss::GrantLoss,
) -> Result<()> {
    if !loss.echoable || crate::restore_at_rest::home_wait::blocks_execution(tx, &loss.flow_id)? {
        return Ok(());
    }
    let key = grant_lost_key(&loss.flow_id, &loss.provider, &loss.grant);
    let body = context_json(&DecisionContext::GrantLost {
        provider: loss.provider.clone(),
        grant: loss.grant.clone(),
        grant_label: loss.grant_label.clone(),
        refused_at_ms: loss.lost_at_ms,
    })
    .to_string();
    let open: Option<i64> = tx
        .query_row(
            "SELECT seq FROM decision_cards WHERE dedup_key=?1 AND state='open'",
            [&key],
            |r| r.get(0),
        )
        .optional()?;
    match open {
        Some(seq) => {
            tx.execute("UPDATE decision_cards SET card=?2,run_id=?3,version=?4,instance=?5,revision=revision+1 WHERE seq=?1",params![seq,body,loss.run_id,loss.version,loss.revision])?;
        }
        None => {
            tx.execute("INSERT OR IGNORE INTO decision_cards(dedup_key,kind,flow_id,version,run_id,instance,card,state,created_at) VALUES (?1,'grant_lost',?2,?3,?4,?5,?6,'open',?7)",params![key,loss.flow_id,loss.version,loss.run_id,loss.revision,body,loss.lost_at_ms])?;
        }
    }
    Ok(())
}

/// Close grant-loss cards whose loss no longer stands, so an old choice
/// cannot change the current flow.
pub(crate) fn close_stale_grants(tx: &Transaction, flow_id: &str, now_ms: i64) -> Result<()> {
    close_stale(tx, DecisionKind::GrantLost, flow_id, now_ms)
}

/// Close the question whether to turn an automatically stopped flow on again,
/// once the flow runs again or the operator paused or uninstalled it. The
/// owner's own pause leaves the automatic stop, and so the card, in place.
pub(crate) fn close_stale_reenable(tx: &Transaction, flow_id: &str, now_ms: i64) -> Result<()> {
    close_stale(tx, DecisionKind::Reenable, flow_id, now_ms)
}

/// Replacement makes earlier offers to resume old copies stale, even when
/// the independent stop that originally prompted the question still stands.
pub(crate) fn withdraw_reenable_for_replacement(
    tx: &Transaction,
    flow_id: &str,
    now_ms: i64,
) -> Result<()> {
    for card in select(
        tx,
        "WHERE kind='reenable' AND flow_id=?1 AND state='open'",
        [flow_id],
    )? {
        withdraw(tx, &card, now_ms)?;
    }
    Ok(())
}

/// Close the flow's open cards of one kind that no longer stand. Store the
/// original endpoint and card id in decision_withdrawals so retraction survives
/// restarts and provider outages.
fn close_stale(tx: &Transaction, kind: DecisionKind, flow_id: &str, now_ms: i64) -> Result<()> {
    for card in select(
        tx,
        "WHERE kind=?1 AND flow_id=?2 AND state='open'",
        params![kind.as_str(), flow_id],
    )? {
        match stands_at(tx, &card, now_ms) {
            Ok(true) => continue,
            Ok(false) => {}
            // An unreadable question can't be asked, and must not keep the flow
            // from being switched.
            Err(CoreError::Corrupt(_)) if kind == DecisionKind::Reenable => {}
            Err(error) => return Err(error),
        }
        withdraw(tx, &card, now_ms)?;
    }
    Ok(())
}

fn withdraw(tx: &Transaction, card: &DecisionRecord, now_ms: i64) -> Result<()> {
    // A card with an id was raised on its recorded provider; one without
    // never reached a provider and has nothing to withdraw.
    if let (Some(id), Some(path)) = (&card.elicitation_id, &card.consent_path) {
        tx.execute(
            "INSERT OR IGNORE INTO decision_withdrawals(consent_path,elicitation_id) VALUES (?1,?2)",
            params![path.key(), id],
        )?;
    }
    tx.execute(
        "UPDATE decision_cards SET state='stale',answered_at=?2 WHERE seq=?1 AND state='open'",
        params![card.seq, now_ms],
    )?;
    Ok(())
}

/// Close and withdraw the open cards about calls of a run that ends without a
/// decision.
pub(crate) fn withdraw_run_cards(tx: &Transaction, run_id: &str, now_ms: i64) -> Result<()> {
    for card in select(
        tx,
        "WHERE kind='reconcile' AND run_id=?1 AND state='open'",
        [run_id],
    )? {
        withdraw(tx, &card, now_ms)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "decisions_resume_tests.rs"]
mod resume_tests;

#[cfg(test)]
mod presentation_tests {
    use super::*;

    fn assert_phone_prompt(actual: String, expected: String) {
        assert_eq!(actual, expected);
        assert!(actual.chars().count() <= 200, "{actual}");
        assert!(!actual.contains(['\n', '\r']), "{actual}");
    }

    #[test]
    fn no_answer_lines_fit_the_consent_request_contract() {
        for (text, expected) in [
            (
                GRANT_LOST_NO_ANSWER,
                "If you don't answer, Automations keeps checking in the background and changes nothing.",
            ),
            (
                RECONCILE_NO_ANSWER,
                "If nobody decides within a day, this run ends and the automation goes on. Its next run may do the same step again.",
            ),
            (
                RECONCILE_NO_ANSWER_ONCE,
                "If nobody decides within a day, this run ends.",
            ),
        ] {
            assert_eq!(text, expected);
            assert!((1..=200).contains(&text.chars().count()));
            assert_eq!(text, text.trim());
            assert!(
                !text
                    .chars()
                    .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
            );
        }
    }

    #[test]
    fn decision_titles_name_each_situation_and_fit_the_phone_limit() {
        for (kind, expected) in [
            (
                DecisionKind::Reconcile,
                "A run of flow-x may not have finished",
            ),
            (DecisionKind::Reenable, "flow-x was disabled"),
            (DecisionKind::GrantLost, "flow-x lost a permission"),
        ] {
            assert_eq!(title("flow-x", kind), expected);
            assert!(title(&"x".repeat(256), kind).chars().count() <= 80);
        }
    }

    #[test]
    fn grant_lost_prompt_uses_the_plain_module_name_or_falls_back_to_its_id() {
        let context = DecisionContext::GrantLost {
            provider: "plexus".into(),
            grant: "grant".into(),
            grant_label: "Read access".into(),
            refused_at_ms: 1_777_593_600_000,
        };
        for (display_name, provider) in [
            (Some("Service Connections"), "Service Connections"),
            (None, "plexus"),
        ] {
            assert_phone_prompt(
                prompt("flow-x", &context, &TimeZone::UTC, |_| {
                    display_name.map(str::to_owned)
                }),
                format!(
                    "flow-x stopped because {provider} refused one of its permissions at 2026-05-01 00:00 UTC. Check now tries the permission again. Keep disabled stops checking."
                ),
            );
        }
    }

    #[test]
    fn reconcile_prompt_uses_the_plain_module_name_and_keeps_the_tool_name() {
        let context = DecisionContext::Reconcile {
            run_id: "run-x".into(),
            run_admitted_at_ms: 1_777_593_600_000,
            step: None,
            call_key: "call-x".into(),
            op: "mock.post".into(),
            attempts: 1,
            unknown_reason: UnknownReason::ConnectionLost,
        };
        for (display_name, provider) in [
            (Some("Service Connections"), "Service Connections"),
            (None, "mock"),
        ] {
            assert_phone_prompt(
                prompt("flow-x", &context, &TimeZone::UTC, |_| {
                    display_name.map(str::to_owned)
                }),
                format!(
                    "flow-x sent a call to {provider} (post) at 2026-05-01 00:00 UTC, and then the connection closed before a reply came. Automations can't tell whether it took effect."
                ),
            );
        }
    }

    #[test]
    fn reconcile_reasons_do_not_name_inner_module_ids() {
        for (reason, expected) in [
            (
                UnknownReason::BasalRestarted,
                "Automations restarted before the reply was saved",
            ),
            (
                UnknownReason::ProviderLostRun,
                "the provider lost track of the run it had accepted",
            ),
        ] {
            assert_eq!(what_happened(reason), expected);
        }
    }

    #[test]
    fn reenable_prompts_pluralize_limits_and_repetition() {
        for (reason, limit, saturated_windows, limit_unit, repetition) in [
            (DisabledReason::RunLimitSaturated, 1, 1, "run", ""),
            (
                DisabledReason::RunLimitSaturated,
                2,
                2,
                "runs",
                " 2 times in a row",
            ),
            (DisabledReason::DispatchLimitSaturated, 1, 1, "call", ""),
            (
                DisabledReason::DispatchLimitSaturated,
                2,
                2,
                "calls",
                " 2 times in a row",
            ),
            (DisabledReason::DispatchLimitSaturated, 3, 1, "calls", ""),
        ] {
            let context = DecisionContext::Reenable {
                disabled_at_ms: 1_777_593_600_000,
                disabled_reason: reason,
                limit,
                window_ms: 60_000,
                saturated_windows,
            };
            assert_phone_prompt(
                prompt("flow-x", &context, &TimeZone::UTC, |_| None),
                format!(
                    "Automations stopped flow-x at 2026-05-01 00:00 UTC because it reached its limit of {limit} {limit_unit} per minute{repetition}."
                ),
            );
        }
    }

    /// Istanbul has no short name in the zone database, so its offset stands there.
    #[test]
    fn times_are_in_the_given_zone_with_its_short_name_or_offset() {
        let zoned = |name| crate::schedule::spec::zone(name).unwrap();
        for (ms, zone, expected) in [
            (
                1_777_593_600_000,
                zoned("Europe/Madrid"),
                "2026-05-01 02:00 CEST",
            ),
            (
                1_798_304_400_000,
                zoned("Europe/Madrid"),
                "2026-12-26 18:00 CET",
            ),
            (
                1_777_593_600_000,
                zoned("Europe/Istanbul"),
                "2026-05-01 03:00 +03",
            ),
            (1_777_593_600_000, TimeZone::UTC, "2026-05-01 00:00 UTC"),
        ] {
            assert_eq!(clock(ms, &zone), expected);
        }
    }

    #[test]
    fn the_computers_zone_is_used_and_utc_without_one() {
        use crate::schedule::spec::{system_zone, with_system_zone_for_test};
        for (zone, expected) in [
            (Some("America/New_York"), "2026-04-30 20:00 EDT"),
            (None, "2026-05-01 00:00 UTC"),
        ] {
            with_system_zone_for_test(zone, || {
                assert_eq!(clock(1_777_593_600_000, &system_zone()), expected);
            });
        }
    }
}
