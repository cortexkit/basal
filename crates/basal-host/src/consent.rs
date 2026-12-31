//! Install and operator decision cards use the consent provider, which delivers answers
//! to an attached [`DecisionSink`] until accepted, including after a restart.

#[cfg(any(test, feature = "test-support"))]
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
#[cfg(any(test, feature = "test-support"))]
use std::sync::{Mutex, MutexGuard};

use crate::{DisabledReason, SinkError, UnknownReason};

/// One install card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallCard {
    /// Stable for the version the card shows: raising the same card twice
    /// shows one card.
    pub card_id: String,
    pub flow_id: String,
    pub version: u32,
    /// The card's fields as JSON, everything the operator needs to approve
    /// the exact code: flow id, version, purpose, author, trigger, sinks, status targets, claims, ops, facts,
    /// model cost cap, placement, warnings, code hash and code, and the dry run's
    /// summary. When raising through core, also include the local card's stored
    /// `install_id` string: core requires it when advertising `flow-install-id/v1`.
    pub fields: serde_json::Value,
}

/// The decision on a card.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CardDecision {
    Approve,
    Reject,
}

/// A decision as the consent plane delivers it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionEvent {
    pub card_id: String,
    pub decision: CardDecision,
    /// Who decided, as the consent plane attests it.
    pub decided_by: String,
}

/// Which operator decision a decision card asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionKind {
    /// What happened to a call whose outcome basal could not prove.
    Reconcile,
    /// Whether a flow that is held back runs: one that the runtime disabled for
    /// sustained saturation, or a new copy of one that a person removed.
    Reenable,
    /// Re-check a lost grant or stop polling; neither choice grants access.
    GrantLost,
}

impl DecisionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reconcile => "reconcile",
            Self::Reenable => "reenable",
            Self::GrantLost => "grant_lost",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "reconcile" => Some(Self::Reconcile),
            "reenable" => Some(Self::Reenable),
            "grant_lost" => Some(Self::GrantLost),
            _ => None,
        }
    }
}

/// One option of a decision card. Exactly one option of a card declines:
/// it is the card's default. Expiry never applies a choice; an explicit
/// declining choice may stop background restoration without enabling anything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionOption {
    pub id: String,
    pub label: String,
    pub decline: bool,
}

/// The `disabled_reason` of a re-enable card for a new copy of an automation,
/// held back because a person removed an earlier one. It tells that card apart from one about a saturated limit, whose
/// reasons are those of [`DisabledReason`].
pub const REMOVED_BY_PERSON: &str = "removed_by_person";

/// What a decision card is about, typed: the facts the card's body carries
/// and its prompt is written from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecisionContext {
    GrantLost {
        provider: String,
        grant: String,
        grant_label: String,
        refused_at_ms: i64,
    },
    /// One call of a run whose outcome basal cannot prove.
    Reconcile {
        run_id: String,
        /// When the run was admitted, in ms since the Unix epoch.
        run_admitted_at_ms: i64,
        /// The step the script was in when it issued the call, when known.
        /// basal's worker does not report steps to the parent, so basal's
        /// own cards leave it out.
        step: Option<String>,
        /// The call's journal key (its idempotency key).
        call_key: String,
        /// The op the call went to, as `module.op`.
        op: String,
        /// How many times the call has been sent.
        attempts: u32,
        unknown_reason: UnknownReason,
    },
    /// One auto-disable of a flow, with the rule's numbers as they were when
    /// it tripped.
    Reenable {
        disabled_at_ms: i64,
        disabled_reason: DisabledReason,
        /// The per-window limit that tripped: runs admitted for
        /// `run_limit_saturated`, calls dispatched for
        /// `dispatch_limit_saturated`.
        limit: u32,
        window_ms: u64,
        /// How many saturated windows in a row tripped the rule.
        saturated_windows: u32,
    },
    /// A copy of a template that an agent wants to start with exactly these
    /// settings, although a person removed an earlier one like it.
    ResumeRemoved {
        /// When the new copy was held back. When the person removed the earlier
        /// one isn't known.
        disabled_at_ms: i64,
        /// The agent the automation works for.
        agent_id: String,
        /// The template it is a copy of.
        template: String,
        /// Tells the new copy from earlier ones that had the same flow id.
        incarnation: u64,
        /// The copy's validated settings: an object of texts and whole numbers.
        params: serde_json::Value,
        /// When the automation would end by itself, in ms since the Unix epoch.
        /// `None` means that it runs until someone stops it.
        expires_at: Option<i64>,
        /// The hash of the approved code, in lowercase hex.
        code_hash: String,
    },
}

impl DecisionContext {
    pub fn kind(&self) -> DecisionKind {
        match self {
            Self::Reconcile { .. } => DecisionKind::Reconcile,
            Self::Reenable { .. } | Self::ResumeRemoved { .. } => DecisionKind::Reenable,
            Self::GrantLost { .. } => DecisionKind::GrantLost,
        }
    }

    /// Reads [`Self::ResumeRemoved`] from its JSON fields. Every field must be
    /// there, `expires_at` too, and no other one may be, so a field that this
    /// version doesn't know can't be lost on the way to the person.
    pub fn resume_removed(
        fields: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self, &'static str> {
        const FIELDS: [&str; 8] = [
            "agent_id",
            "code_hash",
            "disabled_at_ms",
            "disabled_reason",
            "expires_at",
            "incarnation",
            "params",
            "template",
        ];
        if fields.keys().any(|key| !FIELDS.contains(&key.as_str())) {
            return Err("unknown field");
        }
        let text = |name: &'static str| {
            fields
                .get(name)
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
                .ok_or(name)
        };
        if text("disabled_reason")? != REMOVED_BY_PERSON {
            return Err("disabled_reason");
        }
        Ok(Self::ResumeRemoved {
            disabled_at_ms: fields
                .get("disabled_at_ms")
                .and_then(serde_json::Value::as_i64)
                .ok_or("disabled_at_ms")?,
            agent_id: text("agent_id")?,
            template: text("template")?,
            incarnation: fields
                .get("incarnation")
                .and_then(serde_json::Value::as_u64)
                .ok_or("incarnation")?,
            params: fields
                .get("params")
                .filter(|params| params.is_object())
                .cloned()
                .ok_or("params")?,
            expires_at: match fields.get("expires_at") {
                Some(serde_json::Value::Null) => None,
                Some(value) => Some(value.as_i64().ok_or("expires_at")?),
                None => return Err("expires_at"),
            },
            code_hash: text("code_hash")?,
        })
    }
}

/// The name in `templates/` of a template, which the Catalog installs under a
/// longer one.
pub(crate) fn local_template(template: &str) -> &str {
    template
        .strip_prefix("cortexkit--flow-")
        .unwrap_or(template)
}

/// What a card calls a copy of one of basal's own templates. `None` for any
/// other template.
pub fn automation_noun(template: &str) -> Option<&'static str> {
    Some(match local_template(template) {
        "watch-file" => "file watch",
        "watch-git" => "Git watch",
        "watch-github" => "GitHub watch",
        "github-ci-watch" => "CI failure watch",
        "github-repo-events" => "GitHub activity watch",
        "review-findings" => "review feedback watch",
        "remind-at" => "reminder",
        "remind-every" => "repeated reminder",
        "daily-check-in" => "daily check-in",
        _ => return None,
    })
}

/// `text` with every character that a person can't see, or that reorders the
/// text around it, written as `\u{…}` with its code point. A space at either end
/// is written that way too. Different texts always look different: a backslash
/// that would start such an escape by itself is escaped as well.
pub fn visible_text(text: &str) -> String {
    use std::fmt::Write as _;
    let inner_start = text.len() - text.trim_start_matches(' ').len();
    let inner_end = text.trim_end_matches(' ').len();
    let mut shown = String::with_capacity(text.len());
    for (at, c) in text.char_indices() {
        let end_space = c == ' ' && (at < inner_start || at >= inner_end);
        if end_space || hidden(c) || (c == '\\' && text[at..].starts_with("\\u{")) {
            write!(shown, "\\u{{{:x}}}", u32::from(c)).expect("a String takes any text");
        } else {
            shown.push(c);
        }
    }
    shown
}

/// Whether `c` shows nothing, looks like an ordinary space without being one, or
/// changes the direction or shape of the text beside it.
fn hidden(c: char) -> bool {
    c.is_control()
        || matches!(c,
            '\u{a0}' | '\u{ad}' | '\u{34f}' | '\u{61c}' | '\u{115f}'..='\u{1160}' | '\u{1680}'
            | '\u{17b4}'..='\u{17b5}' | '\u{180b}'..='\u{180f}' | '\u{2000}'..='\u{200f}'
            | '\u{2028}'..='\u{202f}' | '\u{205f}'..='\u{206f}' | '\u{2800}' | '\u{3164}'
            | '\u{fe00}'..='\u{fe0f}' | '\u{feff}' | '\u{ffa0}' | '\u{fff0}'..='\u{fffb}'
            | '\u{1bca0}'..='\u{1bca3}' | '\u{1d173}'..='\u{1d17a}' | '\u{e0000}'..='\u{e0fff}')
}

/// One operator decision card: a question only the operator may answer
/// (reconcile an unknown call, re-enable a stopped flow, or handle a lost
/// grant), raised by basal itself rather than by an agent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionCard {
    /// The consent plane's deduplication key: raising a card under a key
    /// whose card is still open refreshes or replaces that pending card.
    /// basal's own cards always carry one.
    pub dedup_key: Option<String>,
    pub flow_id: String,
    pub version: u32,
    pub context: DecisionContext,
    pub title: String,
    pub prompt: String,
    /// What happens on expiry when it differs from explicitly choosing the default.
    pub no_answer: Option<String>,
    /// Lowercase hex digest of what is being decided.
    pub args_digest: Option<String>,
    pub options: Vec<DecisionOption>,
    /// How long the card stays open. Expiry never applies a choice in basal.
    pub expires_in_ms: u64,
    pub require_presence: bool,
    /// The zone in which the card's texts show times. The typed context keeps
    /// them in ms since the Unix epoch.
    pub time_zone: jiff::tz::TimeZone,
}

/// A time as a decision card shows it: in `zone`, with the zone's short name, or
/// its offset if it has none. `None` for a time that no calendar has.
pub fn card_time(ms: i64, zone: &jiff::tz::TimeZone) -> Option<String> {
    let time = jiff::Timestamp::from_millisecond(ms).ok()?;
    Some(
        time.to_zoned(zone.clone())
            .strftime("%Y-%m-%d %H:%M %Z")
            .to_string(),
    )
}

impl DecisionCard {
    pub fn decision(&self) -> DecisionKind {
        self.context.kind()
    }

    /// The run, for a reconcile card.
    pub fn run_id(&self) -> Option<&str> {
        match &self.context {
            DecisionContext::Reconcile { run_id, .. } => Some(run_id),
            DecisionContext::Reenable { .. }
            | DecisionContext::ResumeRemoved { .. }
            | DecisionContext::GrantLost { .. } => None,
        }
    }

    /// The unknown call's journal key, for a reconcile card.
    pub fn call_key(&self) -> Option<&str> {
        match &self.context {
            DecisionContext::Reconcile { call_key, .. } => Some(call_key),
            DecisionContext::Reenable { .. }
            | DecisionContext::ResumeRemoved { .. }
            | DecisionContext::GrantLost { .. } => None,
        }
    }
}

/// An answer to a decision card, as the consent plane delivers it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionAnswer {
    /// The context that the consent plane echoes, for the cards whose answer
    /// counts only for exactly the context that was shown. For a grant_lost card
    /// that is the provider, grant reference, label and refusal time, and for a
    /// card about a removed automation everything in its context. `None` for
    /// every other card.
    pub grant_context: Option<DecisionContext>,
    pub elicitation_id: String,
    /// The option chosen; `None` when the card expired unanswered, which
    /// never applies its default as an action.
    pub choice: Option<String>,
    pub presence_verified: bool,
    /// The card's deduplication key, when the consent plane echoes it.
    pub dedup_key: Option<String>,
    pub flow_id: String,
    pub version: u32,
    pub decision: DecisionKind,
    pub run_id: Option<String>,
    pub call_key: Option<String>,
}

/// The `consent/v1` provider that owns a decision, by its catalog module id.
/// Provider identity is retained even when the provider is temporarily absent
/// from the daemon catalog, so a card's answers and withdrawal always go back
/// to the provider that holds it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum DecisionPath {
    Consent(String),
}

impl DecisionPath {
    /// The stored form, `consent:<provider>`.
    pub fn key(&self) -> String {
        match self {
            Self::Consent(provider) => format!("consent:{provider}"),
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        key.strip_prefix("consent:")
            .filter(|p| !p.trim().is_empty())
            .map(|p| Self::Consent(p.to_owned()))
    }
}

/// The consent plane could not take the card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsentError {
    /// Vault preparations succeeded, but core explicitly refused the install.
    InstallRefusedWithSecrets(Box<ConsentError>),
    /// It cannot be reached, or none is configured. Raising again later is
    /// safe: the card id makes it idempotent.
    Unavailable(String),
    /// The request never left this computer, so the other side holds nothing
    /// from it. Only preparing a vault statement reports this.
    NeverSent(String),
    /// It refused the card.
    Refused(String),
    /// The consent provider refused a withdrawal with a code.
    WithdrawalRefused { code: String, message: String },
    /// A secret-declaring install cannot proceed without vault approval.
    Secret {
        code: String,
        retryable: bool,
        vault_message: Option<String>,
        vault_detail: Option<serde_json::Value>,
    },
    /// It refused the card's author: the agent scope the card names is not a
    /// live agent session core knows. `code` is core's refusal code
    /// (`flow_install_scope_unknown` or `flow_install_scope_ended`). The
    /// card was received and answered, so this is not a lost reply, and
    /// raising the same card again cannot succeed: the install has to come
    /// from a route under a live scope.
    AuthorScope { code: String, message: String },
}

impl fmt::Display for ConsentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InstallRefusedWithSecrets(error) => write!(f, "{error}"),
            Self::Unavailable(e) | Self::NeverSent(e) => {
                write!(f, "consent plane unavailable: {e}")
            }
            Self::Refused(e) => write!(f, "consent plane refused the card: {e}"),
            Self::WithdrawalRefused { code, message } => {
                write!(f, "consent plane refused the withdrawal: {code}: {message}")
            }
            Self::Secret {
                code, retryable, ..
            } => {
                write!(f, "secret approval refused ({code}, retryable={retryable})")
            }
            Self::AuthorScope { code, message } => write!(
                f,
                "consent plane refused the card's author ({code}): the agent scope it names is not a live agent session in core: {message}"
            ),
        }
    }
}

impl std::error::Error for ConsentError {}

/// Where decisions are delivered. An error means the decision was not
/// recorded; the consent plane keeps it and delivers it again.
pub trait DecisionSink: Send + Sync {
    /// Every provider this owner has stored cards, cursors or withdrawals on.
    fn decision_paths(&self) -> Result<Vec<DecisionPath>, SinkError> {
        Ok(Vec::new())
    }

    /// The thread that reads the answers has panicked, so no answer arrives any
    /// more. The owner ends the program, which then starts anew.
    fn reader_panicked(&self, _why: &str) {}

    /// Whether this owner has cards on `path` whose answers still need polling.
    fn has_open_cards_on(&self, _path: &DecisionPath) -> Result<bool, SinkError> {
        Ok(false)
    }

    fn answer_cursor(&self, _path: &DecisionPath) -> Result<i64, SinkError> {
        Ok(0)
    }

    fn save_answer_cursor(&self, _path: &DecisionPath, _cursor: i64) -> Result<(), SinkError> {
        Ok(())
    }

    fn ack_pending(&self, _path: &DecisionPath) -> Result<bool, SinkError> {
        Ok(true)
    }

    fn answer_acked(&self, _path: &DecisionPath, _cursor: i64) -> Result<(), SinkError> {
        Ok(())
    }

    fn save_answer_page(
        &self,
        path: &DecisionPath,
        cursor: i64,
        _finding: Option<&str>,
    ) -> Result<(), SinkError> {
        self.save_answer_cursor(path, cursor)
    }

    /// The provider's store went back behind `from`, the position stored here.
    /// Stores the start of its feed as the position, with no ack owed, and marks
    /// the open cards there to be sent again: the older store may not have them.
    fn answers_went_back(&self, _path: &DecisionPath, _from: i64) -> Result<(), SinkError> {
        Ok(())
    }

    /// The provider's ids of the cards on `path` that count as open here and
    /// that the provider has confirmed. A card that is about to be sent again
    /// isn't one of them, nor is an approved one that only waits for keys.
    fn confirmed_cards_on(&self, _path: &DecisionPath) -> Result<Vec<String>, SinkError> {
        Ok(Vec::new())
    }

    /// The provider has no record of these cards any more, although its answers
    /// are read to their end. Marks each one that is still open to be sent again,
    /// as [`DecisionSink::answers_went_back`] does with all of them.
    fn cards_gone(&self, _path: &DecisionPath, _ids: &[String]) -> Result<(), SinkError> {
        Ok(())
    }

    /// The answers of `path` have been read to their end for the first time
    /// since this sink was attached, or since the provider's store went back.
    /// Cards that waited for that can be sent now (see [`Consent::answers_read`]).
    fn answers_read(&self, _path: &DecisionPath) {}

    /// Returns false when no stored attempt recognizes this answer.
    fn answer_install_on(
        &self,
        _path: &DecisionPath,
        _answer: &InstallAnswer,
    ) -> Result<bool, SinkError> {
        Ok(false)
    }

    /// A retention tombstone has no binding and can never authorize approval.
    fn expire_install_on(
        &self,
        _path: &DecisionPath,
        _elicitation_id: &str,
    ) -> Result<bool, SinkError> {
        Ok(false)
    }

    /// After retention, the feed supplies only the settled card's id, not its
    /// body or historical choice. Close that id on this path without an action.
    fn expire_on(&self, _path: &DecisionPath, _id: &str) -> Result<(), SinkError> {
        Err(SinkError("decision retention handling unavailable".into()))
    }

    fn expire_record_on(&self, path: &DecisionPath, id: &str) -> Result<bool, SinkError> {
        self.expire_on(path, id).map(|()| true)
    }

    fn decide(&self, decision: &DecisionEvent) -> Result<(), SinkError>;

    /// Applies an answer from the provider on `path` to a decision card. An
    /// error means it was not recorded; the provider keeps it and delivers it
    /// again.
    fn answer_on(&self, path: &DecisionPath, answer: &DecisionAnswer) -> Result<(), SinkError>;

    fn answer_decision_record_on(
        &self,
        path: &DecisionPath,
        answer: &DecisionAnswer,
    ) -> Result<bool, SinkError> {
        self.answer_on(path, answer).map(|()| true)
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Deserialize, serde::Serialize,
)]
pub enum InstallKind {
    Flow,
    Package,
    /// A per-agent catalog attempt uses the ordinary flow_install wire kind.
    CatalogCopy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum InstallChoice {
    Approved,
    Declined,
    Expired,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct InstallAnswer {
    pub kind: InstallKind,
    pub elicitation_id: String,
    pub dedup_key: Option<String>,
    pub subject: String,
    pub version: u32,
    pub code_hash: String,
    pub binding: serde_json::Value,
    pub attempt: u32,
    pub choice: InstallChoice,
    pub presence_verified: bool,
}

/// The vault's prepared, unsigned grant for one key: a `fleet-grant/v1`
/// record and its one-row `grant-payload/v2` payload, carried on the install
/// card byte for byte for the approving device to sign.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct VaultGrant {
    pub record_b64url: String,
    pub payload_b64url: String,
}

/// What an install card carries for one key. A forwarding vault answers with
/// a statement for Approvals to show; a fleet-mode vault answers with a grant.
/// Each serializes as the member Approvals reads on a `flow_install.secrets[]`
/// entry: `statement_b64url` or `grant`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(untagged)]
pub enum CarriedApproval {
    Statement { statement_b64url: String },
    Grant { grant: VaultGrant },
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct PreparedStatement {
    pub request_id: String,
    #[serde(flatten)]
    pub carried: CarriedApproval,
    /// For a statement, when its request expires; for a grant, the record's
    /// `deliver_until_ms`.
    pub expires_at_ms: i64,
    #[serde(skip)]
    pub requires_entry_card: bool,
    #[serde(skip)]
    pub requires_fleet_statement_card: bool,
    #[serde(skip)]
    pub fleet_key: Option<crate::flow_install_keys::Key>,
}

impl PreparedStatement {
    /// The statement's bytes, or `None` for a grant.
    pub fn statement_b64url(&self) -> Option<&str> {
        match &self.carried {
            CarriedApproval::Statement { statement_b64url } => Some(statement_b64url),
            CarriedApproval::Grant { .. } => None,
        }
    }

    pub fn is_grant(&self) -> bool {
        matches!(self.carried, CarriedApproval::Grant { .. })
    }
}

/// Core's synchronous disposition of an install request. A policy reply is
/// only a claim of approval; basal must independently confirm install status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstallOutcome {
    CardRaised {
        flow_id: String,
        version: u32,
        attempt: i64,
    },
    ApprovedByPolicy {
        rule: String,
        code_hash: String,
    },
}

/// The consent plane, as basal sees it. Implementations must be safe to
/// call from several threads.
pub trait Consent: Send + Sync {
    /// Asks core to authorize an install, by card or by policy. Reusing a card
    /// id is idempotent. Policy replies still require status confirmation.
    fn raise(&self, _card: &InstallCard) -> Result<InstallOutcome, ConsentError> {
        Err(ConsentError::Unavailable(
            "legacy install consent unavailable".into(),
        ))
    }

    /// The catalog snapshot used for the selected install provider's capabilities.
    fn install_catalog(&self) -> Result<(String, Vec<serde_json::Value>), ConsentError> {
        Err(ConsentError::Unavailable(
            "no install consent provider".into(),
        ))
    }

    /// Whether a new card can ask this provider for the person's check.
    fn supports_card_presence(&self, _provider: &str) -> bool {
        false
    }

    /// Whether this provider can display entry and Connect statements on install cards.
    fn supports_entry_statement_cards(&self, _provider: &str) -> bool {
        false
    }

    /// Whether this provider can display fleet entry statements on install cards.
    fn supports_fleet_statement_cards(&self, _provider: &str) -> bool {
        false
    }

    /// Whether this provider can carry the vault's grants on install cards.
    fn supports_flow_install_grants(&self, _provider: &str) -> bool {
        false
    }

    /// Records the daemon's ID for this computer, which a vault grant's
    /// holder must name. Until it is known, a grant cannot be checked and is
    /// refused.
    fn set_machine_id(&self, _machine_id: &str) {}

    /// Binds card requests and their answer feed to basal's validated store.
    /// An adapter that does not implement this binding may only serve a pristine store.
    fn bind_restore_store(&self, store_id: Option<&str>) -> Result<(), ConsentError> {
        if store_id.is_some() {
            return Err(ConsentError::Unavailable(
                "the consent adapter does not support a restored store".into(),
            ));
        }
        Ok(())
    }

    fn prepare_install_statement(
        &self,
        _flow: &serde_json::Value,
        _secret: &serde_json::Value,
        _connect_ref: Option<&str>,
    ) -> Result<PreparedStatement, ConsentError> {
        Err(ConsentError::Unavailable("no vault configured".into()))
    }

    /// Preserves the distinction between a never-sent request and an unknown outcome.
    fn file_install(
        &self,
        _provider: &str,
        _request: &serde_json::Value,
        _local_card: &InstallCard,
    ) -> Result<String, crate::transport::WireError> {
        Err(crate::transport::WireError::NeverSent(
            "no install consent provider".into(),
        ))
    }

    /// The `consent/v1` provider a new decision card is raised on. The runtime
    /// records it before sending, so even a lost reply leaves the card owned
    /// by that provider; retries never select another one. An adapter without
    /// a provider answers `Unavailable` and the card stays pending.
    fn decision_path(&self) -> Result<DecisionPath, ConsentError> {
        Err(ConsentError::Unavailable(
            "this adapter has no consent/v1 provider for decision cards".into(),
        ))
    }

    /// Raises an operator decision card on `path` and returns the provider's
    /// id for it. Raising under a key whose card is still open updates that
    /// card. An identical refresh keeps its id; changed content may return a
    /// replacement id, which the runtime must retain.
    fn raise_decision_on(
        &self,
        _path: &DecisionPath,
        _card: &DecisionCard,
    ) -> Result<String, ConsentError> {
        Err(ConsentError::Unavailable(
            "this adapter cannot raise decision cards".into(),
        ))
    }

    fn withdraw_decision_on(
        &self,
        _path: &DecisionPath,
        _elicitation_id: &str,
    ) -> Result<(), ConsentError> {
        Err(ConsentError::Unavailable(
            "this adapter cannot withdraw decision cards".into(),
        ))
    }

    /// Whether the answers of `path` have been read to their end since the sink
    /// was attached, and since the provider's store last went back. If not, a
    /// read is ordered, and [`DecisionSink::answers_read`] tells when it is done.
    ///
    /// Ask this before sending a card that may already be with the provider: a
    /// card that was sent without a reply, or that was open when an older store
    /// was put back. The provider finds an earlier copy of a card only while
    /// that copy is open. If the person has answered it, sending the card again
    /// would ask the same question twice, and the answer would be lost. An
    /// adapter without an answer feed has nothing to wait for.
    fn answers_read(&self, _path: &DecisionPath) -> bool {
        true
    }

    /// Tells the consent plane where to deliver decisions. Decisions made
    /// and not yet accepted are delivered again to the new sink.
    fn attach(&self, sink: Arc<dyn DecisionSink>);

    /// A validated card-settled pointer arrived. Reread the answer feed from
    /// the saved cursor; the pointer itself carries no answer or cursor commit.
    fn card_settled(&self) {}

    /// Reread this provider even if the pointer names a retained, closed card.
    fn card_settled_on(&self, _path: DecisionPath) {
        self.card_settled();
    }

    /// The bus that carries the notices of [`Consent::card_settled`] is gone.
    /// Until the next notice arrives, answers have to be looked for on a timer.
    fn card_notices_lost(&self) {}
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
struct State {
    cards: BTreeMap<String, InstallCard>,
    raises: BTreeMap<String, usize>,
    /// Decisions made and not yet accepted by the sink.
    undelivered: Vec<DecisionEvent>,
    install_answers: BTreeMap<String, InstallAnswer>,
    undelivered_install_answers: Vec<InstallAnswer>,
    /// Decision cards by deduplication key, with their elicitation ids.
    decision_cards: BTreeMap<String, (String, DecisionCard)>,
    withdrawn: Vec<String>,
    /// Answers to decision cards not yet accepted by the sink.
    undelivered_answers: Vec<DecisionAnswer>,
    unavailable: bool,
    sink: Option<Arc<dyn DecisionSink>>,
}

/// An in-memory consent plane for tests. Cloning shares the same state.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Default)]
pub struct MockConsent {
    state: Arc<Mutex<State>>,
}

#[cfg(any(test, feature = "test-support"))]
impl MockConsent {
    /// The provider id the mock raises decision cards under.
    pub const PROVIDER: &'static str = "mock-consent";

    pub fn new() -> Self {
        Self::default()
    }

    /// The decision path of every card the mock holds.
    pub fn path() -> DecisionPath {
        DecisionPath::Consent(Self::PROVIDER.into())
    }

    fn on_path(path: &DecisionPath) -> Result<(), ConsentError> {
        if *path == Self::path() {
            Ok(())
        } else {
            Err(ConsentError::Unavailable(format!(
                "the mock holds no cards on {}",
                path.key()
            )))
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        basal_proto::util::lock(&self.state)
    }

    /// Every card raised, by card id.
    pub fn cards(&self) -> Vec<InstallCard> {
        self.lock().cards.values().cloned().collect()
    }

    pub fn card(&self, card_id: &str) -> Option<InstallCard> {
        self.lock().cards.get(card_id).cloned()
    }

    /// How many times a card was raised (the mock shows it once).
    pub fn raise_count(&self, card_id: &str) -> usize {
        self.lock().raises.get(card_id).copied().unwrap_or(0)
    }

    /// Makes raising fail as unreachable until set back.
    pub fn set_unavailable(&self, unavailable: bool) {
        self.lock().unavailable = unavailable;
    }

    /// Decides a raised card, as the operator would from the card, and
    /// delivers the decision to the attached sink. Returns false for a card
    /// never raised.
    pub fn decide(&self, card_id: &str, decision: CardDecision, decided_by: &str) -> bool {
        {
            let mut state = self.lock();
            if !state.cards.contains_key(card_id) {
                return false;
            }
            if let Some(mut answer) = state.install_answers.get(card_id).cloned() {
                answer.choice = match decision {
                    CardDecision::Approve => InstallChoice::Approved,
                    CardDecision::Reject => InstallChoice::Declined,
                };
                state.undelivered_install_answers.push(answer);
            } else {
                state.undelivered.push(DecisionEvent {
                    card_id: card_id.to_owned(),
                    decision,
                    decided_by: decided_by.to_owned(),
                });
            }
        }
        self.redeliver();
        true
    }

    /// Every decision card raised, as last raised.
    pub fn decision_cards(&self) -> Vec<DecisionCard> {
        self.lock()
            .decision_cards
            .values()
            .map(|(_, c)| c.clone())
            .collect()
    }

    pub fn withdrawn_decisions(&self) -> Vec<String> {
        self.lock().withdrawn.clone()
    }

    /// Answers the decision card raised under `dedup_key` with `choice`
    /// (`None` for an expiry) and delivers the answer. Returns false for a
    /// card never raised.
    pub fn answer_decision(&self, dedup_key: &str, choice: Option<&str>) -> bool {
        {
            let mut state = self.lock();
            let Some((elicitation_id, card)) = state.decision_cards.get(dedup_key).cloned() else {
                return false;
            };
            state.undelivered_answers.push(DecisionAnswer {
                grant_context: matches!(
                    card.context,
                    DecisionContext::GrantLost { .. } | DecisionContext::ResumeRemoved { .. }
                )
                .then(|| card.context.clone()),
                elicitation_id,
                choice: choice.map(str::to_owned),
                presence_verified: false,
                dedup_key: card.dedup_key.clone(),
                decision: card.decision(),
                run_id: card.run_id().map(str::to_owned),
                call_key: card.call_key().map(str::to_owned),
                flow_id: card.flow_id,
                version: card.version,
            });
        }
        self.redeliver();
        true
    }

    /// Decisions made and not yet accepted by a sink.
    pub fn undelivered(&self) -> Vec<DecisionEvent> {
        self.lock().undelivered.clone()
    }

    /// Delivers every decision not yet accepted. A sink error leaves it for
    /// the next attempt.
    pub fn redeliver(&self) {
        let (sink, due, answers, installs) = {
            let state = self.lock();
            (
                state.sink.clone(),
                state.undelivered.clone(),
                state.undelivered_answers.clone(),
                state.undelivered_install_answers.clone(),
            )
        };
        let Some(sink) = sink else {
            return;
        };
        for decision in due {
            // The sink is called without the lock held: it may raise cards
            // or read the mock itself.
            if sink.decide(&decision).is_ok() {
                let mut state = self.lock();
                if let Some(i) = state.undelivered.iter().position(|d| *d == decision) {
                    state.undelivered.remove(i);
                }
            }
        }
        for answer in answers {
            if sink.answer_on(&Self::path(), &answer).is_ok() {
                let mut state = self.lock();
                if let Some(i) = state.undelivered_answers.iter().position(|a| *a == answer) {
                    state.undelivered_answers.remove(i);
                }
            }
        }
        for answer in installs {
            if sink.answer_install_on(&Self::path(), &answer).is_ok() {
                let mut state = self.lock();
                if let Some(i) = state
                    .undelivered_install_answers
                    .iter()
                    .position(|a| *a == answer)
                {
                    state.undelivered_install_answers.remove(i);
                }
            }
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Consent for MockConsent {
    fn install_catalog(&self) -> Result<(String, Vec<serde_json::Value>), ConsentError> {
        Ok((Self::PROVIDER.into(), Vec::new()))
    }

    fn file_install(
        &self,
        provider: &str,
        request: &serde_json::Value,
        local_card: &InstallCard,
    ) -> Result<String, crate::transport::WireError> {
        use crate::transport::WireError;
        assert_eq!(provider, Self::PROVIDER);
        self.raise(local_card)
            .map_err(|error| WireError::NeverSent(error.to_string()))?;
        let binding = request["binding"].clone();
        let attempt = u32::try_from(
            binding["attempt"]
                .as_u64()
                .expect("install request attempt"),
        )
        .expect("valid attempt");
        let id = format!("mock-install:{}:{}", local_card.card_id, attempt);
        self.lock().install_answers.insert(
            local_card.card_id.clone(),
            InstallAnswer {
                kind: if request["kind"] == "package" {
                    InstallKind::Package
                } else {
                    InstallKind::Flow
                },
                elicitation_id: id.clone(),
                dedup_key: request["dedup_key"].as_str().map(str::to_owned),
                subject: local_card.flow_id.clone(),
                version: local_card.version,
                code_hash: binding["code_hash"]
                    .as_str()
                    .expect("binding code hash")
                    .into(),
                binding,
                attempt,
                choice: InstallChoice::Approved,
                presence_verified: false,
            },
        );
        Ok(id)
    }

    fn withdraw_decision_on(
        &self,
        path: &DecisionPath,
        elicitation_id: &str,
    ) -> Result<(), ConsentError> {
        Self::on_path(path)?;
        let mut state = self.lock();
        if state.unavailable {
            return Err(ConsentError::Unavailable("mock consent offline".into()));
        }
        state
            .decision_cards
            .retain(|_, (id, _)| id != elicitation_id);
        state.withdrawn.push(elicitation_id.to_owned());
        Ok(())
    }
    fn raise(&self, card: &InstallCard) -> Result<InstallOutcome, ConsentError> {
        let mut state = self.lock();
        if state.unavailable {
            return Err(ConsentError::Unavailable(
                "the mock is set unavailable".into(),
            ));
        }
        *state.raises.entry(card.card_id.clone()).or_insert(0) += 1;
        state
            .cards
            .entry(card.card_id.clone())
            .or_insert_with(|| card.clone());
        Ok(InstallOutcome::CardRaised {
            flow_id: card.flow_id.clone(),
            version: card.version,
            attempt: 1,
        })
    }

    fn decision_path(&self) -> Result<DecisionPath, ConsentError> {
        Ok(Self::path())
    }

    fn raise_decision_on(
        &self,
        path: &DecisionPath,
        card: &DecisionCard,
    ) -> Result<String, ConsentError> {
        Self::on_path(path)?;
        let mut state = self.lock();
        if state.unavailable {
            return Err(ConsentError::Unavailable(
                "the mock is set unavailable".into(),
            ));
        }
        let key = card.dedup_key.clone().unwrap_or_default();
        let next = format!("mock-el-{}", state.decision_cards.len() + 1);
        let entry = state
            .decision_cards
            .entry(key)
            .or_insert_with(|| (next, card.clone()));
        // A raise under an open key updates the card the operator sees.
        entry.1 = card.clone();
        Ok(entry.0.clone())
    }

    fn attach(&self, sink: Arc<dyn DecisionSink>) {
        self.lock().sink = Some(sink);
        self.redeliver();
    }
}
