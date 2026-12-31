//! Consent providers retain answers until basal has durably applied the page.
use crate::catalog_snapshot::Registration;
use crate::consent::{
    CarriedApproval, InstallAnswer, InstallChoice, InstallKind, PreparedStatement,
    REMOVED_BY_PERSON,
};
use crate::transport::{Transport, WireError};
use crate::{
    Consent, ConsentError, DecisionAnswer, DecisionCard, DecisionContext, DecisionKind,
    DecisionPath, DecisionSink, InstallCard, InstallOutcome,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Core's refusal of a scope author whose scope it does not own, or that
/// carries no agent.
pub const SCOPE_UNKNOWN: &str = "flow_install_scope_unknown";
/// Core's refusal of a scope author whose scope is no longer live.
pub const SCOPE_ENDED: &str = "flow_install_scope_ended";

/// Reads the vault's refusal of `secret.request_flow_approval`. `class` is the
/// refusal's class when the vault answered with an error in the reply body;
/// when present it decides: `permanent` is never retried and `transient` is.
/// Without it (a wire refusal), the code decides.
fn vault_statement_error(
    failure: WireError,
    connected_provider: bool,
    class: Option<&str>,
) -> ConsentError {
    if let WireError::Refused { code, message } | WireError::RefusedDetails { code, message, .. } =
        &failure
        && code == crate::flow_grant::CLIENT_FEATURE_REQUIRED
    {
        tracing::info!(vault_message = %message, "vault requires flow install grants");
        return grant_card_unsupported(Some(message.clone()).filter(|m| !m.is_empty()));
    }
    let (code, message, detail) = match failure {
        WireError::Refused { code, message } => (code, Some(message), None),
        WireError::RefusedDetails {
            code,
            message,
            detail,
        } => (code, Some(message), Some(detail)),
        WireError::Typed(refusal) => (
            refusal.reason.as_str().into(),
            refusal.message.map(String::from),
            refusal.detail,
        ),
        WireError::NeverSent(_) => {
            return ConsentError::NeverSent("the vault could not be asked".into());
        }
        _ => return ConsentError::Unavailable("vault did not return a flow statement".into()),
    };
    let vault_message = message.filter(|message| !message.is_empty());
    tracing::info!(
        vault_code = %code,
        vault_message = vault_message.as_deref().unwrap_or_default(),
        "vault refused flow key approval"
    );
    let retryable = match class {
        Some("permanent") => false,
        Some("transient") => true,
        _ => !matches!(
            code.as_str(),
            "invalid_params" | "limit_exceeded" | "not_found" | "secret_setup_incomplete"
        ),
    };
    let (code, retryable) = if connected_provider {
        provider_statement_code(code, retryable)
    } else {
        (code, retryable)
    };
    ConsentError::Secret {
        code,
        retryable,
        vault_message,
        vault_detail: detail,
    }
}

fn provider_statement_code(code: String, retryable: bool) -> (String, bool) {
    match code.as_str() {
        "entry_choice_required" => ("secret_vault_choice_required".into(), false),
        _ => (code, retryable),
    }
}

/// The vault answers this computer's key approvals with grants (it runs in
/// fleet mode), but this install can't carry one: Approvals or the vault
/// doesn't list the capability, so the request did not ask for grants.
fn grant_card_unsupported(vault_message: Option<String>) -> ConsentError {
    ConsentError::Secret {
        code: SECRET_CARD_UNSUPPORTED.into(),
        retryable: false,
        vault_message: Some(vault_message.unwrap_or_else(|| {
            "it answered with a signed grant, which Approvals can't carry on this install card yet"
                .into()
        })),
        vault_detail: None,
    }
}

fn provider_statement_use_matches(scope: &Value, secret: &Value) -> bool {
    let target = &secret["target"];
    let Some((expected_methods, methods)) = secret["methods"]
        .as_array()
        .zip(scope["methods"].as_array())
    else {
        return false;
    };
    target["host"]
        .as_str()
        .is_some_and(|host| scope["host"] == host)
        && target["path"]
            .as_str()
            .is_some_and(|path| scope["path_prefix"] == path)
        && scope["location"]
            .as_str()
            .is_some_and(|location| crate::builtins::net::parse_secret_location(location).is_ok())
        && methods.len() == expected_methods.len()
        && expected_methods
            .iter()
            .all(|method| methods.contains(method))
}

fn decode_flow_statement(encoded: &str) -> Option<Value> {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let bytes = URL_SAFE_NO_PAD.decode(encoded).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn legacy_flow_statement(kind: Option<&str>) -> bool {
    matches!(
        kind,
        Some(
            "ck-secret-flow-statement/v1"
                | "ck-secret-flow-statement/v2"
                | "ck-secret-flow-statement/v3"
        )
    )
}

const CONNECT_STATEMENT_V1: &str = "ck-secret-flow-connect-statement/v1";
const CONNECT_STATEMENT_V2: &str = "ck-secret-flow-connect-statement/v2";
const CREDENTIAL_STATEMENT_V1: &str = "ck-secret-flow-credential-statement/v1";
const CREDENTIAL_STATEMENT_V2: &str = "ck-secret-flow-credential-statement/v2";

fn fleet_entry_statement(kind: Option<&str>) -> bool {
    matches!(kind, Some(CONNECT_STATEMENT_V2 | CREDENTIAL_STATEMENT_V2))
}

impl PreparedStatement {
    /// Resume needs confirmation even on a single computer. The vault can
    /// report connection and credential requests, but not requests that
    /// identify a secret only by name (`ck-secret-flow-statement/v1` to `/v3`).
    /// Ordinary installs keep their existing choice of when to wait.
    pub fn resume_key(&self) -> Option<crate::flow_install_keys::Key> {
        use crate::flow_install_keys::{Key, Kind};
        if let Some(key) = &self.fleet_key {
            return Some(key.clone());
        }
        let statement = decode_flow_statement(self.statement_b64url()?)?;
        let (kind, entry) = match statement["v"].as_str()? {
            CONNECT_STATEMENT_V1 => (Kind::Connect, "connect"),
            CREDENTIAL_STATEMENT_V1 => (Kind::Credential, "credential"),
            _ => return None,
        };
        let name = statement[entry]["name"]
            .as_str()
            .filter(|s| !s.is_empty())?;
        Some(Key {
            kind,
            name: name.into(),
        })
    }
}

/// Recognize a stored entry's format for diagnostics, not as proof of approval.
pub fn is_fleet_approval_entry(entry: &Value) -> bool {
    entry["grant"].is_object()
        || entry["statement_b64url"]
            .as_str()
            .and_then(decode_flow_statement)
            .is_some_and(|statement| {
                statement["mode"] == "fleet" && fleet_entry_statement(statement["v"].as_str())
            })
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct FleetConnection {
    pub provider: String,
    pub connect_ref: String,
    pub vault: String,
}

/// Extract the Add key target from an already checked, stored fleet statement.
pub fn stored_fleet_connection(entry: &Value) -> Option<FleetConnection> {
    let statement = decode_flow_statement(entry["statement_b64url"].as_str()?)?;
    if statement["v"] != CONNECT_STATEMENT_V2 || statement["mode"] != "fleet" {
        return None;
    }
    let connect = &statement["connect"];
    let vault = statement["member_id"].as_str()?;
    let member = vault.strip_prefix("fed-computer:")?;
    if member.len() != 32 || !member.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(FleetConnection {
        provider: connect["provider"].as_str()?.to_owned(),
        connect_ref: connect["connect_ref"].as_str()?.to_owned(),
        vault: vault.to_owned(),
    })
}

pub(crate) fn error(e: WireError) -> ConsentError {
    match e {
        WireError::Refused { code, .. } | WireError::RefusedDetails { code, .. }
            if code == "secret_statement_mismatch" =>
        {
            ConsentError::Secret {
                code,
                retryable: false,
                vault_message: None,
                vault_detail: None,
            }
        }
        WireError::Refused { code, message } | WireError::RefusedDetails { code, message, .. }
            if code == SCOPE_UNKNOWN || code == SCOPE_ENDED =>
        {
            ConsentError::AuthorScope { code, message }
        }
        WireError::Refused { code, message } | WireError::RefusedDetails { code, message, .. } => {
            ConsentError::Refused(format!("{code}: {message}"))
        }
        other => ConsentError::Unavailable(other.to_string()),
    }
}
/// Install cards are owned by core and identified by flow, version and attempt.
/// Generic elicitation replies cannot confirm an install request.
pub fn decode_install_outcome(reply: &Value) -> Result<InstallOutcome, ConsentError> {
    match reply.get("outcome") {
        Some(Value::String(outcome)) if outcome == "card_raised" => {
            let flow_id = reply["flow_id"].as_str().filter(|id| !id.is_empty());
            let version = reply["version"]
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .filter(|v| *v > 0);
            let attempt = reply["attempt"].as_i64().filter(|a| *a > 0);
            match (flow_id, version, attempt) {
                (Some(flow_id), Some(version), Some(attempt)) => Ok(InstallOutcome::CardRaised {
                    flow_id: flow_id.into(),
                    version,
                    attempt,
                }),
                _ => Err(ConsentError::Unavailable(
                    "install card is missing a valid flow, version or attempt".into(),
                )),
            }
        }
        Some(Value::String(outcome)) if outcome == "approved_by_policy" => {
            let rule = reply["rule"].as_str().filter(|rule| !rule.is_empty());
            let hash = reply["code_hash"]
                .as_str()
                .filter(|hash| crate::core_host::is_code_hash(hash));
            match (rule, hash) {
                (Some(rule), Some(code_hash)) => Ok(InstallOutcome::ApprovedByPolicy {
                    rule: rule.into(),
                    code_hash: code_hash.into(),
                }),
                _ => Err(ConsentError::Unavailable(
                    "policy approval is missing a valid rule or code hash".into(),
                )),
            }
        }
        _ => Err(ConsentError::Unavailable("unknown install outcome".into())),
    }
}

fn field<'a>(v: &'a Value, name: &str) -> Result<&'a str, ConsentError> {
    v.get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| ConsentError::Refused(format!("card is missing {name}")))
}
/// The `flow.install_request` for an install card, without the dry run's
/// plain-language text: see [`request_for`].
pub fn request(card: &InstallCard) -> Result<Value, ConsentError> {
    request_for(card, false)
}

/// The capability core lists in the daemon catalog when its install request
/// accepts `flow_install.dry_run_text`.
pub const FLOW_INSTALL_DRY_RUN_TEXT_V1: &str = "flow-install-dry-run-text/v1";

/// Core accepts a stable, basal-minted identity for each install request.
pub const FLOW_INSTALL_ID_V1: &str = "flow-install-id/v1";
pub const FLOW_INSTALL_SECRETS_V1: &str = "flow-install-secrets/v1";
pub const ENTRY_STATEMENT_CARDS: &str = "flow-install-entry-statements/v1";
pub const FLEET_STATEMENT_CARDS: &str = "flow-install-fleet-statements/v1";
pub const SECRET_CARD_UNSUPPORTED: &str = "secret_card_unsupported";
pub const SECRET_CARD_UNSUPPORTED_MESSAGE: &str =
    "Approvals can't show this kind of key approval yet";
pub const FLEET_STATEMENT_CARD_UNSUPPORTED_MESSAGE: &str =
    "Approvals can't show fleet statements on install cards yet";

/// The `flow.install_request` for an install card. With `dry_run_text`, and
/// when the card holds one, the body also carries the dry run in plain words
/// (`{summary, would, problems}`) beside the raw `dry_run_summary`; core
/// refuses keys it does not know, so this is set only when core lists
/// [`FLOW_INSTALL_DRY_RUN_TEXT_V1`]. Without it the request is exactly what
/// an older core expects.
pub fn request_for(card: &InstallCard, dry_run_text: bool) -> Result<Value, ConsentError> {
    let f = &card.fields;
    let hash = field(f, "code_hash")?;
    let script = field(&f["code"], "script")?;
    let manifest = field(&f["code"], "manifest")?;
    let author = f
        .get("wire_author")
        .cloned()
        .ok_or_else(|| ConsentError::Refused("card is missing its attested author".into()))?;
    author_kind(&author)?;
    // Core takes `placement` as optional, rendering "not stated" when it is
    // absent, and refuses an empty string. So it is sent only when the
    // manifest states one; the manifest itself never holds an empty one.
    let placement = f["placement"].as_str().filter(|p| !p.is_empty());
    // No form carries `session_ref`: core finds an agent's session in the
    // scope the author names, and a scope author sent with one is refused.
    let result = json!({"kind":"flow_install","title":format!("Install flow {} v{}",card.flow_id,card.version),
        "prompt":field(f,"purpose")?,"options":[{"id":"approve","label":"Approve","effect":"grant"},{"id":"decline","label":"Decline","effect":"decline"}],
        "default":"decline","urgency":"normal","on_expiry":"deny","material_damage":false,"late_execution":"notify_only",
        "args_digest":hash,"dedup_key":format!("flow_install:{}:{}",card.flow_id,card.version),
        "target":{"kind":"flow","label":format!("{} v{}",card.flow_id,card.version)},"facts":[],
        "preview":{"label":"Code","text":script},"expires_in_ms":DECISION_EXPIRES_IN_MS,
        "flow_install":{"flow_id":card.flow_id,"version":card.version,"code_hash":hash,"script":script,"manifest_json":manifest,
             "author":author,"warnings":f["warnings"].as_array().map(|warnings| warnings.iter().map(|w| json!({"code":w["kind"],"detail":w["text"]})).collect::<Vec<_>>()).unwrap_or_default(),"dry_run_summary":f["dry_run_summary"]}});
    let mut result = result;
    if let (Some(per_run), Some(usd), Some(window)) = (
        f["model_cost_usd"]["per_run"].as_f64(),
        f["model_cost_usd"]["usd"].as_f64(),
        f["model_cost_usd"]["window"].as_str(),
    ) {
        result["facts"] = json!([{"label":"Classifier dollar budget",
            "value":format!("${per_run} per run; ${usd} per rolling {window}")}]);
    }
    if let Some(placement) = placement {
        result["flow_install"]["placement"] = json!(placement);
    }
    if dry_run_text && f["dry_run_text"].is_object() {
        result["flow_install"]["dry_run_text"] = f["dry_run_text"].clone();
    }
    Ok(result)
}

/// The `effect` value basal sends on every action option of a
/// `flow_decision` card, as core's contract names it. The contract may
/// rename it to `grant`, so the name is held in this one constant.
pub const DECISION_ACTION_EFFECT: &str = "choose";
/// The `effect` value of a card's declining option, the one that does
/// nothing and is the default.
pub const DECISION_DECLINE_EFFECT: &str = "decline";
/// How long core keeps a decision card open before it expires to its
/// default: core's maximum, a day.
pub const DECISION_EXPIRES_IN_MS: u64 = 86_400_000;

// Local caps keep each phone fact row readable. Separately, the consent
// service limits the complete request envelope to 1,310,720 bytes.
const DECISION_FACTS_MAX_COUNT: usize = 4;
const DECISION_FACT_LABEL_MAX_BYTES: usize = 32;
const DECISION_FACT_VALUE_MAX_BYTES: usize = 200;
// A card about a removed automation shows every setting in full, so it has
// limits of its own and is refused, never cut, when a value doesn't fit. A
// template has at most 16 settings, whose names have at most 32 bytes. A text
// setting has at most 4096 bytes, and `visible_text` turns one byte into at most
// six. The consent service sets no limit for a fact.
const RESUME_FACTS_MAX_COUNT: usize = 24;
const RESUME_FACT_LABEL_MAX_BYTES: usize = 64;
const RESUME_FACT_VALUE_MAX_BYTES: usize = 6 * 4096;
const CONSENT_REQUEST_ENVELOPE_MAX_BYTES: usize = 1_310_720;

/// Builds the consent request for a basal decision card shown to the operator.
/// prefrontal (core) validates the v2 request envelope and typed decision
/// body; its pinned examples define those core-owned fields. Basal derives the
/// phone's plain-text facts from that same body and may add durable
/// `dedup_key` or `args_digest` keys when a production record has them.
///
/// These cards are operator-only, so the request has no `author` or `subject`;
/// core also refuses `session_ref` and `parent_session_ref`, even when null.
/// `scope` names the flow for core's scope check when no `args_digest` exists.
/// The builder refuses invalid options, expiry, facts, or typed decision bodies
/// before sending them. This version does not assume support for `no_answer`.
pub fn decision_request(card: &DecisionCard) -> Result<Value, ConsentError> {
    decision_request_for_provider(card, false, None)
}

pub(crate) fn decision_request_for_provider(
    card: &DecisionCard,
    supports_card_no_answer: bool,
    restore_store: Option<&str>,
) -> Result<Value, ConsentError> {
    let refused = |why: &str| {
        Err(ConsentError::Refused(format!(
            "decision card for flow {}: {why}",
            card.flow_id
        )))
    };
    if !(2..=4).contains(&card.options.len()) {
        return refused("a card has 2 to 4 options");
    }
    let mut ids: Vec<&str> = card.options.iter().map(|o| o.id.as_str()).collect();
    ids.sort_unstable();
    ids.dedup();
    if ids.len() != card.options.len()
        || card
            .options
            .iter()
            .any(|o| o.id.trim().is_empty() || o.label.trim().is_empty())
    {
        return refused("option ids are distinct and not empty, and labels not empty");
    }
    let declines: Vec<&str> = card
        .options
        .iter()
        .filter(|o| o.decline)
        .map(|o| o.id.as_str())
        .collect();
    let [default] = declines.as_slice() else {
        return refused("exactly one option declines");
    };
    if let Some(problem) = body_problem(card) {
        return refused(problem);
    }
    if card.decision() == DecisionKind::GrantLost
        && (card.options.len() != 2
            || !card
                .options
                .iter()
                .any(|o| o.id == "check_now" && !o.decline)
            || !card
                .options
                .iter()
                .any(|o| o.id == "keep_disabled" && o.decline))
    {
        return refused("a grant-loss card offers check_now and keep_disabled");
    }
    if matches!(card.context, DecisionContext::ResumeRemoved { .. })
        && (card.options.len() != 2
            || !card
                .options
                .iter()
                .any(|o| o.id == "reenable" && !o.decline)
            || !card.options.iter().any(|o| o.id == "keep" && o.decline))
    {
        return refused("a card about a removed automation offers reenable and keep");
    }
    if card.expires_in_ms == 0 || card.expires_in_ms > DECISION_EXPIRES_IN_MS {
        return refused("a card expires within a day");
    }
    let options: Vec<Value> = card
        .options
        .iter()
        .map(|o| {
            let effect = if o.decline {
                DECISION_DECLINE_EFFECT
            } else {
                DECISION_ACTION_EFFECT
            };
            json!({"id":o.id,"label":o.label,"effect":effect})
        })
        .collect();
    let flow_decision = flow_decision_body(card);
    let facts = match &card.context {
        DecisionContext::ResumeRemoved {
            template,
            params,
            expires_at,
            ..
        } => match resume_facts(template, params, *expires_at, &card.time_zone) {
            Ok(facts) => facts,
            Err(problem) => return refused(problem),
        },
        DecisionContext::GrantLost { .. }
        | DecisionContext::Reconcile { .. }
        | DecisionContext::Reenable { .. } => {
            let facts = decision_facts(&flow_decision, &card.time_zone);
            if let Some(problem) = facts_problem(&facts) {
                return refused(problem);
            }
            facts
        }
    };
    let target = match &card.context {
        DecisionContext::ResumeRemoved { template, .. } => resume_label(template),
        _ => card.flow_id.clone(),
    };
    let mut request = json!({"kind":"flow_decision","title":card.title,"prompt":card.prompt,
        "options":options,"default":default,"urgency":"normal","on_expiry":"deny",
        "material_damage":false,"late_execution":"notify_only",
        "scope":{"flow_id":card.flow_id},"target":{"kind":"flow","label":target},
        "expires_in_ms":card.expires_in_ms,"flow_decision":flow_decision});
    request["facts"] = json!(facts);
    if let Some(key) = &card.dedup_key {
        request["dedup_key"] = json!(key);
    }
    if let Some(digest) = &card.args_digest {
        request["args_digest"] = json!(digest);
    }
    if card.require_presence {
        request["require_presence"] = json!(true);
    }
    if supports_card_no_answer && let Some(text) = &card.no_answer {
        request["no_answer"] = json!(text);
    }
    if let Some(store_id) = restore_store {
        request["binding"] = json!({"restore_store":store_id});
    }
    let envelope = json!({"method":"consent.request","params":request});
    if serde_json::to_vec(&envelope)
        .map(|bytes| bytes.len() > CONSENT_REQUEST_ENVELOPE_MAX_BYTES)
        .unwrap_or(true)
    {
        return refused("a consent request fits within the 1,310,720-byte envelope limit");
    }
    Ok(envelope["params"].clone())
}

/// What core would refuse in a card's body, if anything: a blank flow id or
/// one over 256 bytes, a version of 0 for versioned decisions; on a reconcile card a blank or
/// overlong run id or call key, no attempts, or an op that is not two or
/// more dot-separated segments of lowercase letters, digits, `_` and `-`,
/// at most 128 bytes; on a re-enable card a zero limit, window or
/// saturated-window count; on a card about a removed automation a blank or
/// overlong agent or template id, or a code hash that isn't lowercase hex; on a
/// grant-loss card a blank provider or
/// label, or an empty or over-4-KiB opaque grant.
pub fn body_problem(card: &DecisionCard) -> Option<&'static str> {
    let id_ok = |id: &str| !id.trim().is_empty() && id.len() <= 256;
    if !id_ok(&card.flow_id) || (card.version == 0 && card.decision() != DecisionKind::GrantLost) {
        return Some("a card names a flow; versioned decisions need a version above 0");
    }
    match &card.context {
        DecisionContext::GrantLost {
            provider,
            grant,
            grant_label,
            ..
        } => {
            if provider.trim().is_empty()
                || provider.len() > 256
                || grant.is_empty()
                || grant.len() > 4096
                || grant_label.trim().is_empty()
            {
                Some("a grant-loss card names a provider, a grant within 4 KiB, and a label")
            } else {
                None
            }
        }
        DecisionContext::Reconcile {
            run_id,
            call_key,
            op,
            attempts,
            ..
        } => {
            let segment_ok = |s: &str| {
                !s.is_empty()
                    && s.bytes().all(|b| {
                        b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-'
                    })
            };
            let op_ok =
                op.len() <= 128 && op.split('.').count() >= 2 && op.split('.').all(segment_ok);
            if !id_ok(run_id) || !id_ok(call_key) {
                Some("a reconcile card names its run and call")
            } else if !op_ok {
                Some("a reconcile card's op is `module.op` in lowercase segments")
            } else if *attempts == 0 {
                Some("a reconcile card's call was sent at least once")
            } else {
                None
            }
        }
        DecisionContext::Reenable {
            limit,
            window_ms,
            saturated_windows,
            ..
        } => (*limit == 0 || *window_ms == 0 || *saturated_windows == 0)
            .then_some("a re-enable card's limit, window and saturated windows are above 0"),
        DecisionContext::ResumeRemoved {
            agent_id,
            template,
            code_hash,
            ..
        } => {
            if !id_ok(agent_id) || !id_ok(template) {
                Some("a card about a removed automation names its agent and template")
            } else if !crate::core_host::is_code_hash(code_hash) {
                Some("a card about a removed automation has a lowercase hex code hash")
            } else {
                None
            }
        }
    }
}

/// The typed `flow_decision` body of a card, tagged by `decision`: for a
/// reconcile card `run_id`, `run_admitted_at_ms`, `step` (only when known),
/// `call_key`, `op` (`module.op`), `attempts` and `unknown_reason`; for a
/// re-enable card `disabled_at_ms`, `disabled_reason`, `limit`, `window_ms`
/// and `saturated_windows`, or for an automation that a person removed
/// `disabled_at_ms`, `disabled_reason` (`removed_by_person`), `agent_id`,
/// `template`, `incarnation`, `params`, `expires_at` (null without an end) and
/// `code_hash`; for grant loss `provider`, `grant`, `grant_label`
/// and `refused_at_ms`, without `version`. Core refuses any other key and any reason
/// outside its closed sets.
pub fn flow_decision_body(card: &DecisionCard) -> Value {
    let mut body = json!({"flow_id":card.flow_id,
        "decision":card.decision().as_str()});
    if card.decision() != DecisionKind::GrantLost {
        body["version"] = json!(card.version);
    }
    match &card.context {
        DecisionContext::GrantLost {
            provider,
            grant,
            grant_label,
            refused_at_ms,
        } => {
            body["provider"] = json!(provider);
            body["grant"] = json!(grant);
            body["grant_label"] = json!(grant_label);
            body["refused_at_ms"] = json!(refused_at_ms);
        }
        DecisionContext::Reconcile {
            run_id,
            run_admitted_at_ms,
            step,
            call_key,
            op,
            attempts,
            unknown_reason,
        } => {
            body["run_id"] = json!(run_id);
            body["run_admitted_at_ms"] = json!(run_admitted_at_ms);
            if let Some(step) = step {
                body["step"] = json!(step);
            }
            body["call_key"] = json!(call_key);
            body["op"] = json!(op);
            body["attempts"] = json!(attempts);
            body["unknown_reason"] = json!(unknown_reason.as_str());
        }
        DecisionContext::Reenable {
            disabled_at_ms,
            disabled_reason,
            limit,
            window_ms,
            saturated_windows,
        } => {
            body["disabled_at_ms"] = json!(disabled_at_ms);
            body["disabled_reason"] = json!(disabled_reason.as_str());
            body["limit"] = json!(limit);
            body["window_ms"] = json!(window_ms);
            body["saturated_windows"] = json!(saturated_windows);
        }
        DecisionContext::ResumeRemoved {
            disabled_at_ms,
            agent_id,
            template,
            incarnation,
            params,
            expires_at,
            code_hash,
        } => {
            body["disabled_at_ms"] = json!(disabled_at_ms);
            body["disabled_reason"] = json!(REMOVED_BY_PERSON);
            body["agent_id"] = json!(agent_id);
            body["template"] = json!(template);
            body["incarnation"] = json!(incarnation);
            body["params"] = params.clone();
            body["expires_at"] = json!(expires_at);
            body["code_hash"] = json!(code_hash);
        }
    }
    body
}

/// Plain-text facts for display on the phone, derived only from the typed body.
fn decision_facts(body: &Value, zone: &jiff::tz::TimeZone) -> Vec<Value> {
    let mut facts = Vec::with_capacity(DECISION_FACTS_MAX_COUNT);
    match body["decision"].as_str() {
        Some("reconcile") => {
            push_fact(
                &mut facts,
                "Run",
                format_fact_time(body["run_admitted_at_ms"].as_i64(), zone),
            );
            push_fact(&mut facts, "Step", body["step"].as_str().map(str::to_owned));
            let call = body["op"]
                .as_str()
                .zip(body["attempts"].as_u64())
                .map(|(op, attempt)| format!("{op}, attempt {attempt}"));
            push_fact(&mut facts, "Call in doubt", call);
            let why = body["unknown_reason"]
                .as_str()
                .and_then(unknown_reason_fact)
                .map(str::to_owned);
            push_fact(&mut facts, "Why unknown", why);
        }
        Some("reenable") => {
            push_fact(
                &mut facts,
                "Disabled at",
                format_fact_time(body["disabled_at_ms"].as_i64(), zone),
            );
            let why = body["disabled_reason"]
                .as_str()
                .zip(body["limit"].as_u64())
                .zip(body["window_ms"].as_u64())
                .zip(body["saturated_windows"].as_u64())
                .and_then(|(((reason, limit), window_ms), windows)| {
                    let (singular, plural) = match reason {
                        "dispatch_limit_saturated" => ("call", "calls"),
                        "run_limit_saturated" => ("run", "runs"),
                        _ => return None,
                    };
                    let limit_unit = counted_word(limit, singular, plural);
                    let window_unit = counted_word(windows, "window", "windows");
                    Some(format!(
                        "It hit its limit of {limit} {limit_unit} per {} window in {windows} {window_unit} in a row.",
                        format_window(window_ms)
                    ))
                });
            push_fact(&mut facts, "Why disabled", why);
        }
        Some("grant_lost") => {
            push_fact(
                &mut facts,
                "Provider",
                body["provider"].as_str().map(str::to_owned),
            );
            push_fact(
                &mut facts,
                "Grant",
                body["grant_label"].as_str().map(str::to_owned),
            );
            push_fact(
                &mut facts,
                "Refused at",
                format_fact_time(body["refused_at_ms"].as_i64(), zone),
            );
        }
        _ => {}
    }
    facts
}

/// The settings of one of basal's own templates with the titles that its manifest
/// gives them, in the order in which a card shows them. Another template's
/// settings can mean something else even under the same names, so it has none.
fn setting_titles(template: &str) -> &'static [(&'static str, &'static str)] {
    match crate::consent::local_template(template) {
        "watch-file" => &[
            ("path", "File"),
            ("condition", "Wake when the file"),
            ("text", "Text"),
            ("every", "Check every"),
            NOTE,
        ],
        "watch-git" => &[
            ("repo", "Repository"),
            ("ref", "Ref"),
            ("condition", "Wake when"),
            ("pattern", "Commit subject contains"),
            ("every", "Check every"),
            NOTE,
        ],
        "watch-github" => &[
            ("repo", "Repository"),
            ("kind", "Kind"),
            ("number", "Number"),
            ("state", "Wake when"),
            NOTE,
        ],
        "github-ci-watch" => &[
            ("repo", "Repositories"),
            ("branch", "Branches"),
            ("main_branch", "Main branch"),
            NOTE,
        ],
        "github-repo-events" | "review-findings" => &[("repo", "Repository")],
        "remind-at" => &[("at", "When"), NOTE],
        "remind-every" => &[("at", "Times and days"), ("zone", "Time zone"), NOTE],
        "daily-check-in" => &[("at", "Daily time and days"), ("zone", "Time zone")],
        _ => &[],
    }
}
/// What the owner is told when the automation acts. It can be long, so it is the
/// last row.
const NOTE: (&str, &str) = ("note", "Note for the Fonso");
/// The value shown for an empty text.
const NOT_SET: &str = "Not set";

fn resume_label(template: &str) -> String {
    let noun = crate::consent::automation_noun(template).unwrap_or("automation");
    let (first, rest) = noun.split_at(1);
    format!("{}{rest}", first.to_ascii_uppercase())
}

/// What the automation that would start is and does: which kind it is, each
/// of its settings, and when it ends. Nothing is cut or left out; a value that
/// can't be shown in full is an error.
fn resume_facts(
    template: &str,
    params: &Value,
    expires_at: Option<i64>,
    zone: &jiff::tz::TimeZone,
) -> Result<Vec<Value>, &'static str> {
    let params = params
        .as_object()
        .ok_or("a card about a removed automation has settings")?;
    let titles = setting_titles(template);
    let mut rows = vec![match crate::consent::automation_noun(template) {
        Some(_) => ("Automation".to_owned(), resume_label(template)),
        None => (
            "Template".to_owned(),
            crate::consent::visible_text(template),
        ),
    }];
    let mut note = None;
    for (name, title) in titles {
        let Some(value) = params.get(*name) else {
            continue;
        };
        let row = (
            (*title).to_owned(),
            setting_value(template, name, value, zone)?,
        );
        if *name == NOTE.0 {
            note = Some(row);
        } else {
            rows.push(row);
        }
    }
    let mut others: Vec<(&String, &Value)> = params
        .iter()
        .filter(|(name, _)| titles.iter().all(|(known, _)| known != name))
        .collect();
    others.sort_unstable_by_key(|(name, _)| *name);
    for (name, value) in others {
        rows.push((
            neutral_label(name, value)?,
            setting_value(template, name, value, zone)?,
        ));
    }
    let ends = match expires_at {
        Some(at) => format_fact_time(Some(at), zone)
            .ok_or("a card about a removed automation says when it ends")?,
        None => "Until stopped".into(),
    };
    rows.push(("Ends".into(), ends));
    rows.extend(note);
    if rows.len() > RESUME_FACTS_MAX_COUNT {
        return Err("a card about a removed automation has too many settings to show");
    }
    if rows.iter().any(|(label, value)| {
        label.len() > RESUME_FACT_LABEL_MAX_BYTES || value.len() > RESUME_FACT_VALUE_MAX_BYTES
    }) {
        return Err("a setting of a removed automation is too long to show in full");
    }
    Ok(rows
        .into_iter()
        .map(|(label, value)| json!({"label":label,"value":value}))
        .collect())
}

/// The label of a setting whose meaning isn't known: its type and its name. The
/// type in front keeps a template from giving its setting the label of another
/// row.
fn neutral_label(name: &str, value: &Value) -> Result<String, &'static str> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err("a setting of a removed automation has a plain name");
    }
    let kind = if value.is_number() { "Number" } else { "Text" };
    Ok(format!("{kind} setting: {name}"))
}

/// One setting in words: an enum value as the template's manifest labels it, a
/// duration, or a time. Any other value is shown as it is stored.
fn setting_value(
    template: &str,
    name: &str,
    value: &Value,
    zone: &jiff::tz::TimeZone,
) -> Result<String, &'static str> {
    let text = match value {
        Value::Number(number) if number.is_i64() || number.is_u64() => {
            return Ok(number.to_string());
        }
        Value::String(text) => text,
        _ => return Err("a setting of a removed automation is a text or a whole number"),
    };
    if text.is_empty() {
        return Ok(NOT_SET.into());
    }
    // A text that says the same as the words for an empty one.
    if text.eq_ignore_ascii_case(NOT_SET) {
        return Ok(format!("“{text}”"));
    }
    let words = match (
        crate::consent::local_template(template),
        name,
        text.as_str(),
    ) {
        ("watch-git", "condition", "ref_exists") => Some("ref exists".into()),
        ("watch-git", "condition", "commit_matching") => Some("new commit".into()),
        ("watch-github", "kind", "pr") => Some("PR".into()),
        ("watch-github", "state", "any_change") => Some("changed".into()),
        ("watch-file" | "watch-git", "every", text) => duration_words(text),
        ("remind-at", "at", text) => exact_time(text, zone),
        _ => None,
    };
    Ok(words.unwrap_or_else(|| crate::consent::visible_text(text)))
}

/// `15m` as `15 minutes`.
fn duration_words(text: &str) -> Option<String> {
    let split = text.find(|c: char| !c.is_ascii_digit())?;
    let count: u64 = text[..split].parse().ok()?;
    let (singular, plural) = match &text[split..] {
        "ms" => ("millisecond", "milliseconds"),
        "s" => ("second", "seconds"),
        "m" => ("minute", "minutes"),
        "h" => ("hour", "hours"),
        "d" => ("day", "days"),
        "w" => ("week", "weeks"),
        _ => return None,
    };
    Some(format!("{count} {}", counted_word(count, singular, plural)))
}

/// A stored time in `zone`, with its seconds unless they are zero.
fn exact_time(text: &str, zone: &jiff::tz::TimeZone) -> Option<String> {
    let at: jiff::Timestamp = text.parse().ok()?;
    if at.as_nanosecond().rem_euclid(60_000_000_000) == 0 {
        return format_fact_time(Some(at.as_millisecond()), zone);
    }
    Some(
        at.to_zoned(zone.clone())
            .strftime("%Y-%m-%d %H:%M:%S%.f %Z")
            .to_string(),
    )
}

fn push_fact(facts: &mut Vec<Value>, label: &str, value: Option<String>) {
    if let Some(value) = fact_value(value.as_deref()) {
        facts.push(json!({"label":label,"value":value}));
    }
}

fn fact_value(value: Option<&str>) -> Option<String> {
    let value = value?;
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("null")
        || trimmed.eq_ignore_ascii_case("none")
    {
        return None;
    }
    if value.len() <= DECISION_FACT_VALUE_MAX_BYTES {
        return Some(value.to_owned());
    }
    let mut end = DECISION_FACT_VALUE_MAX_BYTES - '…'.len_utf8();
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    Some(format!("{}…", &value[..end]))
}

fn facts_problem(facts: &[Value]) -> Option<&'static str> {
    if facts.len() > DECISION_FACTS_MAX_COUNT {
        return Some("a decision request has at most four phone facts");
    }
    for fact in facts {
        let Some(object) = fact.as_object() else {
            return Some("a phone fact is an object");
        };
        if object.len() != 2 {
            return Some("a phone fact has only label and value");
        }
        let (Some(label), Some(value)) = (fact["label"].as_str(), fact["value"].as_str()) else {
            return Some("a phone fact label and value are strings");
        };
        if label.trim().is_empty()
            || label.len() > DECISION_FACT_LABEL_MAX_BYTES
            || label.ends_with(':')
            || value.trim().is_empty()
            || value.eq_ignore_ascii_case("null")
            || value.eq_ignore_ascii_case("none")
            || value.len() > DECISION_FACT_VALUE_MAX_BYTES
        {
            return Some("a phone fact fits basal's display bounds");
        }
    }
    None
}

fn format_fact_time(ms: Option<i64>, zone: &jiff::tz::TimeZone) -> Option<String> {
    crate::consent::card_time(ms?, zone)
}

fn format_window(ms: u64) -> String {
    if ms.is_multiple_of(1000) {
        format!("{}-second", ms / 1000)
    } else {
        format!("{ms}-millisecond")
    }
}

fn counted_word(count: u64, singular: &'static str, plural: &'static str) -> &'static str {
    if count == 1 { singular } else { plural }
}

fn unknown_reason_fact(reason: &str) -> Option<&'static str> {
    Some(match reason {
        "connection_lost" => "The connection closed before a reply came.",
        "reply_timeout" => "No reply came before the call's deadline.",
        "reply_unreadable" => "The reply could not be read.",
        "basal_restarted" => "Basal restarted before the reply was saved.",
        "retries_exhausted" => "The retries ended without a clear answer.",
        "provider_lost_run" => "The provider lost track of the run.",
        _ => return None,
    })
}

/// Reads an answer record of a `flow_decision` card. The provider answers an
/// expired card with state `expired` and the card's default (decline) id as
/// its choice; basal reads every expiry as no choice at all, whatever id it
/// names, so an expiry can never take an action.
pub fn decision_answer(record: &Value) -> Result<DecisionAnswer, ConsentError> {
    let bad = |why: &str| ConsentError::Unavailable(format!("decision answer: {why}"));
    let elicitation_id = record["elicitation_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| bad("no elicitation id"))?;
    let choice = match (
        record["state"].as_str(),
        record["answered_choice_id"].as_str(),
    ) {
        (Some("answered"), Some(choice)) if !choice.is_empty() => Some(choice.to_owned()),
        (Some("expired"), _) => None,
        _ => return Err(bad("unrecognised state")),
    };
    let body = &record["flow_decision"];
    let flow_id = body["flow_id"].as_str().ok_or_else(|| bad("no flow id"))?;
    let decision = body["decision"]
        .as_str()
        .and_then(DecisionKind::parse)
        .ok_or_else(|| bad("unknown decision kind"))?;
    let version = if decision == DecisionKind::GrantLost {
        0
    } else {
        body["version"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| bad("version is invalid"))?
    };
    let text = |name: &str| body[name].as_str().map(str::to_owned);
    let (run_id, call_key) = (text("run_id"), text("call_key"));
    if decision == DecisionKind::Reconcile && (run_id.is_none() || call_key.is_none()) {
        return Err(bad("a reconcile answer names no run or call"));
    }
    let resumed =
        if decision == DecisionKind::Reenable && body["disabled_reason"] == REMOVED_BY_PERSON {
            let mut fields = body.as_object().cloned().unwrap_or_default();
            for name in ["flow_id", "version", "decision"] {
                fields.remove(name);
            }
            Some(DecisionContext::resume_removed(&fields).map_err(bad)?)
        } else {
            None
        };
    Ok(DecisionAnswer {
        presence_verified: record["presence"] == "verified",
        grant_context: if decision == DecisionKind::GrantLost {
            Some(DecisionContext::GrantLost {
                provider: text("provider").ok_or_else(|| bad("no grant provider"))?,
                grant: text("grant").ok_or_else(|| bad("no grant reference"))?,
                grant_label: text("grant_label").ok_or_else(|| bad("no grant label"))?,
                refused_at_ms: body["refused_at_ms"]
                    .as_i64()
                    .ok_or_else(|| bad("no refusal time"))?,
            })
        } else {
            resumed
        },
        elicitation_id: elicitation_id.to_owned(),
        choice,
        dedup_key: record["dedup_key"].as_str().map(str::to_owned),
        flow_id: flow_id.to_owned(),
        version,
        decision,
        run_id,
        call_key,
    })
}

/// The three author forms core accepts on a `flow_install` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorKind {
    /// `{"operator": true}`: the daemon-attested operator (callosum).
    Operator,
    /// `{"scope": "<scope_ref>"}`: an agent, named by the `scope_ref` the
    /// daemon stamped on the route it installed from. Core looks the scope up
    /// in its own records and takes the agent and its session from there.
    Scope,
    /// `{"local": true}`: a local caller the daemon cannot vouch for, shown
    /// by core as an unverified local caller.
    Local,
}

/// Which of core's author forms `author` is: exactly one key, with the value
/// core expects. Anything else is refused rather than sent, so a card never
/// reaches core with an author it would read differently.
pub fn author_kind(author: &Value) -> Result<AuthorKind, ConsentError> {
    let refused = || {
        ConsentError::Refused(format!(
            "the card's author {author} is not {{\"operator\": true}}, {{\"scope\": <scope_ref>}} or {{\"local\": true}}"
        ))
    };
    let object = author
        .as_object()
        .filter(|o| o.len() == 1)
        .ok_or_else(refused)?;
    match object.iter().next() {
        Some((key, Value::Bool(true))) if key == "operator" => Ok(AuthorKind::Operator),
        Some((key, Value::Bool(true))) if key == "local" => Ok(AuthorKind::Local),
        Some((key, Value::String(scope_ref))) if key == "scope" && !scope_ref.is_empty() => {
            Ok(AuthorKind::Scope)
        }
        _ => Err(refused()),
    }
}
struct State {
    transport: Arc<dyn Transport>,
    restore_store: OnceLock<Option<String>>,
    sink: Mutex<Option<Arc<dyn DecisionSink>>>,
    poll_started: AtomicBool,
    card_settled_seen: AtomicBool,
    wake: Mutex<(u64, bool)>,
    cond: Condvar,
    /// Paths whose last poll failed. They are polled again even after their
    /// last card closed, until a page is fully applied and acknowledged.
    retries: Mutex<BTreeSet<DecisionPath>>,
    settled_paths: Mutex<BTreeSet<DecisionPath>>,
    /// Paths whose answers have been read to their end since the sink was
    /// attached, and since their provider's store last went back.
    read: Mutex<BTreeSet<DecisionPath>>,
    /// Paths whose open cards have to be looked up at their provider once the
    /// answers there have been read: at the start of basal, and after the
    /// provider was started again. Its store can then be an older copy that
    /// lacks a card, and nobody would answer that one any more. The answer feed
    /// shows this only if an answer was given since the copy was made.
    unchecked: Mutex<BTreeSet<DecisionPath>>,
    /// The registration of each consent provider at the last look at the
    /// daemon's list of modules, `None` for one that wasn't connected then.
    registrations: Mutex<BTreeMap<String, Option<Registration>>>,
    /// Set while the poller sleeps because no card is open. Changes only under
    /// the `wake` lock.
    idle: AtomicBool,
    watching: AtomicBool,
    poll_lock: Mutex<()>,
    #[cfg(test)]
    waiting: Mutex<polling_tests::Waiting>,
}

const RETRY_MIN: Duration = Duration::from_millis(250);
const RETRY_MAX: Duration = Duration::from_secs(5);
const OPEN_MIN: Duration = Duration::from_secs(5);
const OPEN_MAX: Duration = Duration::from_secs(60);
const POLL_BACKSTOP: Duration = Duration::from_secs(10 * 60);

/// How long the poller waits before it reads the answers again, if neither a
/// new card nor a notice wakes it.
struct PollDelays {
    /// After a failed read, or while a path still owes one.
    retry: Duration,
    /// After a read that left cards open.
    open: Duration,
}

impl Default for PollDelays {
    fn default() -> Self {
        Self {
            retry: RETRY_MIN,
            open: OPEN_MIN,
        }
    }
}

impl PollDelays {
    /// `notices` says whether this process has seen the notice that a card was
    /// answered, and the bus hasn't gone away since. Otherwise nothing shows
    /// that the provider sends one, or that it reaches basal, so an old card
    /// costs a read now and then. A failed read has nothing to do with notices
    /// and is tried again soon, so that a restart of the provider can't hold
    /// answers back until the next notice.
    fn next(&mut self, read: bool, notices: bool) -> Duration {
        if !read {
            let delay = self.retry;
            self.retry = (delay * 2).min(RETRY_MAX);
            return delay;
        }
        self.retry = RETRY_MIN;
        if notices {
            return POLL_BACKSTOP;
        }
        let delay = self.open;
        self.open = (delay * 2).min(OPEN_MAX);
        delay
    }
}

impl State {
    fn restore_store(&self) -> Option<&str> {
        self.restore_store.get().and_then(Option::as_deref)
    }

    /// Waits for a new card, an announced answer or the stop, at most `limit`.
    /// Returns whether something woke it.
    fn wait(&self, seen: u64, limit: Duration) -> bool {
        let mut wake = self.wake.lock().unwrap_or_else(|p| p.into_inner());
        let until = self.now() + limit;
        while wake.0 == seen && !wake.1 {
            let left = until.saturating_duration_since(self.now());
            if left.is_zero() {
                break;
            }
            #[cfg(test)]
            self.waiting.lock().unwrap().left.replace((seen, left));
            wake = self
                .cond
                .wait_timeout(wake, left)
                .unwrap_or_else(|p| p.into_inner())
                .0;
        }
        #[cfg(test)]
        self.waiting.lock().unwrap().left.take();
        wake.0 != seen
    }

    fn now(&self) -> Instant {
        #[cfg(test)]
        {
            let waiting = self.waiting.lock().unwrap();
            waiting.stopped.unwrap_or_else(Instant::now) + waiting.skipped
        }
        #[cfg(not(test))]
        Instant::now()
    }

    fn raised(&self) {
        let mut wake = self.wake.lock().unwrap_or_else(|p| p.into_inner());
        self.idle.store(false, Ordering::Release);
        wake.0 = wake.0.wrapping_add(1);
        self.cond.notify_all();
    }

    /// The consent providers that have been started again since the last look at
    /// the daemon's list of modules. It reads only the copy that the transport
    /// holds and asks nobody.
    fn returned_providers(&self) -> Vec<DecisionPath> {
        let mut known = self.registrations.lock().unwrap_or_else(|p| p.into_inner());
        let Some(catalog) = self.transport.cached_catalog_snapshot() else {
            return Vec::new();
        };
        let mut now: BTreeMap<_, _> = known.keys().map(|id| (id.clone(), None)).collect();
        now.extend(
            catalog
                .modules()
                .filter(|(_, module)| module.provides("consent/v1"))
                .map(|(id, module)| (id.to_owned(), module.registration().cloned())),
        );
        let returned = now
            .iter()
            .filter(|(id, registration)| {
                registration.is_some()
                    && known.get(*id).is_some_and(|before| before != *registration)
            })
            .map(|(id, _)| DecisionPath::Consent(id.clone()))
            .collect();
        *known = now;
        returned
    }

    /// Called at each change of the daemon's list of modules. It wakes the poller
    /// only if a provider is back and a card is open.
    fn modules_changed(&self) {
        let returned = self.returned_providers();
        if returned.is_empty() {
            return;
        }
        let mut wake = self.wake.lock().unwrap_or_else(|p| p.into_inner());
        if self.idle.load(Ordering::Acquire) {
            return;
        }
        self.unchecked
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .extend(returned);
        wake.0 = wake.0.wrapping_add(1);
        self.cond.notify_all();
    }
}

/// Direct install consent and the answer poller for
/// decision cards held by `consent/v1` providers. Core holds no decision
/// cards, so on its own this adapter raises none: [`crate::cingulate_consent`]
/// adds the provider selection.
pub struct CoreConsent {
    catalog: crate::subc_catalog::SubcCatalog,
    state: Arc<State>,
    polling: bool,
    /// The daemon's ID for this computer, once known. A vault grant's holder
    /// must name it.
    machine_id: Mutex<Option<String>>,
}
impl CoreConsent {
    pub fn new(transport: Arc<dyn Transport>) -> Self {
        Self {
            machine_id: Mutex::new(None),
            catalog: crate::subc_catalog::SubcCatalog::new(transport.clone()),
            state: Arc::new(State {
                transport,
                restore_store: OnceLock::new(),
                sink: Mutex::new(None),
                poll_started: AtomicBool::new(false),
                card_settled_seen: AtomicBool::new(false),
                wake: Mutex::new((0, false)),
                cond: Condvar::new(),
                retries: Mutex::new(BTreeSet::new()),
                settled_paths: Mutex::new(BTreeSet::new()),
                read: Mutex::new(BTreeSet::new()),
                unchecked: Mutex::new(BTreeSet::new()),
                registrations: Mutex::new(BTreeMap::new()),
                idle: AtomicBool::new(false),
                watching: AtomicBool::new(false),
                poll_lock: Mutex::new(()),
                #[cfg(test)]
                waiting: Mutex::default(),
            }),
            polling: false,
        }
    }
    pub(crate) fn supports_card_no_answer(&self, provider: &str) -> bool {
        provider == "cingulate" && self.catalog.cached_provides(provider, "card-no-answer/v1")
    }

    pub(crate) fn restore_store(&self) -> Option<&str> {
        self.state.restore_store()
    }

    /// Whether a key approval may ask the vault for a grant: Approvals must be
    /// able to carry it on the install card, and the vault must accept the
    /// `client_features` member that asks for it.
    fn flow_install_grants(&self) -> bool {
        self.supports_flow_install_grants("cingulate")
            && self.catalog.cached_provides(
                "claustrum",
                crate::flow_grant::VAULT_FLOW_APPROVAL_CLIENT_FEATURES,
            )
    }

    /// Record the wake before starting a reader. Otherwise a fast first
    /// pass can finish before the wake and read the same page twice.
    pub(crate) fn raised(&self) {
        self.state.raised();
        self.start_polling();
    }
    #[cfg(test)]
    pub(crate) fn raised_epoch(&self) -> u64 {
        self.state.wake.lock().unwrap().0
    }
    pub fn with_polling(mut self) -> Self {
        self.polling = true;
        self
    }
    /// Also exposed for deterministic tests, which drive pages without sleeping.
    #[cfg(any(test, feature = "test-support"))]
    pub fn poll_once(&self) -> Result<(), ConsentError> {
        poll(&self.state, &decision_paths(&self.state)?)
    }
}

fn attached_sink(state: &State) -> Result<Arc<dyn DecisionSink>, ConsentError> {
    state
        .sink
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
        .ok_or_else(|| ConsentError::Unavailable("decision sink is not attached".into()))
}

fn decision_paths(state: &State) -> Result<Vec<DecisionPath>, ConsentError> {
    attached_sink(state)?.decision_paths().map_err(sink_error)
}

/// The `paths` that still have an open card.
fn open_paths(state: &State, paths: &[DecisionPath]) -> Result<Vec<DecisionPath>, ConsentError> {
    let sink = attached_sink(state)?;
    let mut open = Vec::new();
    for path in paths {
        if sink.has_open_cards_on(path).map_err(sink_error)? {
            open.push(path.clone());
        }
    }
    Ok(open)
}

/// Whether a path must be read even if none of its cards is open here: its
/// provider announced an answer to a card that basal had already closed but
/// may still have to clean up after, or an earlier read of it failed.
fn page_owed(state: &State) -> bool {
    [&state.settled_paths, &state.retries]
        .into_iter()
        .any(|paths| !paths.lock().unwrap_or_else(|p| p.into_inner()).is_empty())
}

/// Whether the poller has anything to ask. With no open card and no page owed,
/// it sends nothing.
fn poll_allowed(state: &State, paths: &[DecisionPath]) -> Result<bool, ConsentError> {
    Ok(page_owed(state) || !open_paths(state, paths)?.is_empty())
}

/// Reads the answers of every path in `paths` that has an open card, and of
/// those that owe a page.
fn poll(state: &State, paths: &[DecisionPath]) -> Result<(), ConsentError> {
    let _guard = state.poll_lock.lock().unwrap_or_else(|p| p.into_inner());
    let sink = attached_sink(state)?;
    // The notice of a change can come before the copy of the list is renewed, so
    // look here as well.
    let returned = state.returned_providers();
    state
        .unchecked
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .extend(returned);
    let mut paths: BTreeSet<_> = paths.iter().cloned().collect();
    // Take the pointers before reading any pages. A pointer arriving during
    // the read must survive that read, even when it names the same provider.
    let settled = std::mem::take(
        &mut *state
            .settled_paths
            .lock()
            .unwrap_or_else(|p| p.into_inner()),
    );
    state
        .retries
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .extend(settled);
    paths.extend(
        state
            .retries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .cloned(),
    );
    let mut problem = None;
    for path in paths {
        let retry = state
            .retries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&path);
        if !retry && !sink.has_open_cards_on(&path).map_err(sink_error)? {
            continue;
        }
        // A failed apply or acknowledgement keeps the path polled even if
        // applying the page closed its last card. Only a full success clears
        // the debt.
        state
            .retries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(path.clone());
        let DecisionPath::Consent(provider) = &path;
        match poll_consent_pages(state, sink.as_ref(), &path, provider) {
            Ok(()) => {
                // Enter the path in `read` before it leaves `retries`. Whoever
                // asks in between then finds it in one of the two and doesn't
                // order a second read.
                let first = state
                    .read
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(path.clone());
                state
                    .retries
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&path);
                if first {
                    sink.answers_read(&path);
                }
                if let Err(error) = look_up_open_cards(state, sink.as_ref(), &path, provider) {
                    problem.get_or_insert(error);
                }
            }
            Err(error) => {
                problem.get_or_insert(error);
            }
        }
    }
    problem.map_or(Ok(()), Err)
}

/// Asks the provider once for each open card on `path` that it has confirmed, if
/// the path is in [`State::unchecked`]. A card that the provider no longer has is
/// marked to be sent again. A card that it has is left to the answer feed. Any
/// other failure leaves the cards as they are until the provider is started again.
fn look_up_open_cards(
    state: &State,
    sink: &dyn DecisionSink,
    path: &DecisionPath,
    provider: &str,
) -> Result<(), ConsentError> {
    let due = state
        .unchecked
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .remove(path);
    if !due {
        return Ok(());
    }
    let mut gone = Vec::new();
    for id in sink.confirmed_cards_on(path).map_err(sink_error)? {
        let reply =
            state
                .transport
                .management(provider, "consent.get", json!({"elicitation_id":id}));
        let Err(error) = reply else { continue };
        match error.refusal_code() {
            // The provider refuses a card that isn't in its store as one of
            // another owner, and one whose content it has deleted as not found.
            // The answers have been read, so the latter has none that still counts.
            Some("elicitation_not_owner" | "elicitation_not_found") => gone.push(id),
            Some(_) => {}
            // Without a reply the other cards would only wait in vain too.
            None => break,
        }
    }
    if gone.is_empty() {
        return Ok(());
    }
    sink.cards_gone(path, &gone).map_err(sink_error)
}

fn install_answer(record: &Value) -> Option<InstallAnswer> {
    let (kind, body, subject, grant, decline) = match record["kind"].as_str() {
        Some("flow_install") => (
            InstallKind::Flow,
            &record["flow_install"],
            "flow_id",
            "approve",
            "decline",
        ),
        Some("package") => (
            InstallKind::Package,
            &record["package"],
            "package",
            "allow",
            "deny",
        ),
        _ => return None,
    };
    let binding = record.get("binding")?;
    let choice = match (
        record["state"].as_str()?,
        record["answered_choice_id"].as_str(),
    ) {
        ("answered", Some(choice)) if choice == grant => InstallChoice::Approved,
        ("answered", Some(choice)) if choice == decline => InstallChoice::Declined,
        ("expired", _) if record["on_expiry"] == "deny" => InstallChoice::Expired,
        _ => return None,
    };
    Some(InstallAnswer {
        presence_verified: record["presence"] == "verified",
        kind,
        elicitation_id: record["elicitation_id"].as_str()?.into(),
        dedup_key: record["dedup_key"].as_str().map(str::to_owned),
        subject: body[subject].as_str()?.into(),
        version: u32::try_from(body["version"].as_u64()?)
            .ok()
            .filter(|version| *version > 0)?,
        code_hash: body["code_hash"]
            .as_str()
            .filter(|hash| crate::core_host::is_code_hash(hash))?
            .into(),
        binding: binding.clone(),
        attempt: u32::try_from(binding["attempt"].as_u64()?)
            .ok()
            .filter(|attempt| *attempt > 0)?,
        choice,
    })
}

/// A bad record produces a finding, not a retry. Only a failure to durably
/// apply a decodable record or to save the page keeps the cursor outstanding.
fn apply_record(
    sink: &dyn DecisionSink,
    path: &DecisionPath,
    record: &Value,
    pristine: bool,
) -> Result<Option<&'static str>, ConsentError> {
    if matches!(record["kind"].as_str(), Some("flow_install" | "package")) {
        let Some(answer) = install_answer(record) else {
            return Ok(Some("undecodable_install_answer"));
        };
        return Ok(
            (!sink.answer_install_on(path, &answer).map_err(sink_error)?)
                .then_some("unmatched_install_answer"),
        );
    }
    if record.get("flow_decision").is_none() {
        if record["state"] == "expired"
            && record["settled_at"].is_i64()
            && (pristine || record.get("binding").is_none())
            && let Some(id) = record["elicitation_id"].as_str()
        {
            let matched = sink.expire_install_on(path, id).map_err(sink_error)?
                || sink.expire_record_on(path, id).map_err(sink_error)?;
            return Ok((!matched).then_some("unmatched_consent_tombstone"));
        }
        return Ok(Some("undecodable_consent_answer"));
    }
    let Ok(answer) = decision_answer(record) else {
        return Ok(Some("undecodable_decision_answer"));
    };
    // Consent requester v1 forbids consent.report_execution for
    // flow_decision cards: these settle policy questions, not execution work.
    let matched = sink.answer_decision_record_on(path, &answer).map_err(|e| {
        ConsentError::Unavailable(format!(
            "applying the answer to {}: {e}",
            answer.elicitation_id
        ))
    })?;
    Ok((!matched).then_some("unmatched_decision_answer"))
}

fn record_matches_restore_store(record: &Value, restore_store: Option<&str>) -> bool {
    match (restore_store, record["binding"].get("restore_store")) {
        (None, None) => true,
        (Some(expected), Some(Value::String(actual))) => expected == actual,
        // A retention tombstone carries no card body or binding. It can only
        // take the exact-id expiry path in apply_record, never apply a choice.
        (Some(_), None) => {
            record.as_object().is_some_and(|fields| fields.len() == 3)
                && record["state"] == "expired"
                && record["settled_at"].is_i64()
                && record["elicitation_id"].is_string()
        }
        _ => false,
    }
}

fn sink_error(error: crate::SinkError) -> ConsentError {
    ConsentError::Unavailable(error.to_string())
}

fn ack_consent(state: &State, provider: &str, cursor: i64) -> Result<(), ConsentError> {
    let reply = state
        .transport
        .management(provider, "consent.ack", json!({"cursor":cursor}))
        .map_err(error)?;
    if reply["ok"] != true {
        return Err(ConsentError::Unavailable(
            "consent provider did not acknowledge the page".into(),
        ));
    }
    Ok(())
}

fn poll_consent_pages(
    state: &State,
    sink: &dyn DecisionSink,
    path: &DecisionPath,
    provider: &str,
) -> Result<(), ConsentError> {
    let mut since = sink.answer_cursor(path).map_err(sink_error)?;
    let mut ack_owed = since > 0 && sink.ack_pending(path).map_err(sink_error)?;
    let mut went_back = false;
    loop {
        let reply = state
            .transport
            .management(provider, "consent.answers", json!({"since":since}))
            .map_err(error)?;
        let records = reply["records"]
            .as_array()
            .ok_or_else(|| ConsentError::Unavailable("answer page has no records".into()))?;
        let cursor = reply["cursor"]
            .as_i64()
            .filter(|c| *c >= since || (*c >= 0 && !went_back))
            .ok_or_else(|| ConsentError::Unavailable("answer cursor is invalid".into()))?;
        if cursor < since {
            // The provider's store went back, and it counts its answers from
            // there again. Store the start as the position before reading from
            // there: until this read succeeds, the provider can count past the
            // old position, and then nothing would show any more that it went
            // back. Answers applied before change nothing, because an answer
            // counts only for the exact card it names. A provider that goes back
            // twice in one poll would keep this loop going, so that is an error.
            went_back = true;
            // The sink asks again now for the cards that the older store may
            // not know. They wait until the answers in it have been read.
            state
                .read
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(path);
            sink.answers_went_back(path, since).map_err(sink_error)?;
            ack_owed = false;
            since = 0;
            continue;
        }
        // The durable cursor covers only fully applied pages. Retrying its ack is
        // safe after a crash or a lost reply, including after the last card
        // closed. Send it only now that the provider still knows this position:
        // it would take a higher one as an ack of answers not read here yet.
        if ack_owed {
            ack_consent(state, provider, since)?;
            sink.answer_acked(path, since).map_err(sink_error)?;
            ack_owed = false;
        }
        let continuation = reply
            .get("continuation")
            .map(|c| {
                c.as_i64()
                    .filter(|c| *c == cursor && *c > since && !records.is_empty())
                    .ok_or_else(|| {
                        ConsentError::Unavailable("answer continuation is invalid".into())
                    })
            })
            .transpose()?;
        let mut problem = None;
        let mut finding = None;
        let restore_store = state.restore_store();
        for record in records {
            // A card left at Approvals can have the same key as a new card.
            // Skip its answer before the sink can match it or refuse the new card.
            if !record_matches_restore_store(record, restore_store) {
                continue;
            }
            match apply_record(sink, path, record, restore_store.is_none()) {
                Err(error) => {
                    problem.get_or_insert(error);
                }
                Ok(Some(error)) => {
                    finding.get_or_insert(error);
                }
                Ok(None) => {}
            }
        }
        if let Some(error) = problem {
            return Err(error);
        }
        // An unchanged empty page must not open a write transaction just
        // because a duplicate pointer or a periodic poll woke the reader.
        if cursor != since {
            sink.save_answer_page(path, cursor, finding)
                .map_err(sink_error)?;
            // The provider's cursor can also cover withdrawals and other owners.
            ack_consent(state, provider, cursor)?;
            sink.answer_acked(path, cursor).map_err(sink_error)?;
        } else if cursor == 0 {
            // Empty initial pages have no durable cursor to save.
            ack_consent(state, provider, cursor)?;
        }
        since = cursor;
        if continuation.is_none() {
            return Ok(());
        }
    }
}
impl Consent for CoreConsent {
    fn bind_restore_store(&self, store_id: Option<&str>) -> Result<(), ConsentError> {
        if self
            .state
            .restore_store
            .get_or_init(|| store_id.map(str::to_owned))
            .as_deref()
            != store_id
        {
            return Err(ConsentError::Unavailable(
                "the consent adapter is already bound to another store".into(),
            ));
        }
        Ok(())
    }

    fn supports_card_presence(&self, provider: &str) -> bool {
        provider == "cingulate" && self.catalog.cached_provides(provider, "card-presence/v1")
    }

    fn supports_entry_statement_cards(&self, provider: &str) -> bool {
        provider == "cingulate"
            && self
                .catalog
                .cached_provides(provider, ENTRY_STATEMENT_CARDS)
    }

    fn supports_fleet_statement_cards(&self, provider: &str) -> bool {
        provider == "cingulate"
            && self
                .catalog
                .cached_provides(provider, FLEET_STATEMENT_CARDS)
    }

    fn supports_flow_install_grants(&self, provider: &str) -> bool {
        provider == "cingulate"
            && self
                .catalog
                .cached_provides(provider, crate::flow_grant::FLOW_INSTALL_GRANTS_V1)
    }

    fn set_machine_id(&self, machine_id: &str) {
        *self.machine_id.lock().unwrap_or_else(|p| p.into_inner()) =
            Some(machine_id.to_owned()).filter(|id| !id.is_empty());
    }

    fn install_catalog(&self) -> Result<(String, Vec<Value>), ConsentError> {
        let catalog = self.state.transport.catalog().map_err(error)?;
        let modules = catalog["modules"]
            .as_array()
            .ok_or_else(|| ConsentError::Unavailable("catalog modules missing".into()))?;
        let provider = "cingulate";
        if !modules.iter().any(|module| {
            module["module_id"] == provider
                && module["capabilities"]["provides"]
                    .as_array()
                    .is_some_and(|caps| caps.iter().any(|cap| cap == "consent/v1"))
        }) {
            return Err(ConsentError::Unavailable(
                "Cingulate does not advertise consent/v1".into(),
            ));
        }
        Ok((provider.into(), modules.clone()))
    }

    fn prepare_install_statement(
        &self,
        flow: &Value,
        secret: &Value,
        connect_ref: Option<&str>,
    ) -> Result<PreparedStatement, ConsentError> {
        let (field, key) = ["provider", "credential", "name"]
            .into_iter()
            .find_map(|field| secret[field].as_str().map(|key| (field, key)))
            .ok_or_else(|| ConsentError::Unavailable("missing vault reference".into()))?;
        let mut request = json!({(field):key,"flow":flow,"target":secret["target"]});
        let connect_ref = connect_ref.filter(|_| field == "provider");
        if let Some(connect_ref) = connect_ref {
            request["connect_ref"] = json!(connect_ref);
        }
        let name = if field == "credential" {
            secret["name"].as_str().ok_or_else(|| {
                ConsentError::Unavailable("vault approval requires a secret name".into())
            })?
        } else {
            key
        };
        if field != "name" {
            request["name"] = json!(name);
        }
        if let Some(methods) = secret.get("methods") {
            request["methods"] = methods.clone();
        }
        let grants = self.flow_install_grants();
        if grants {
            request["client_features"] = json!([crate::flow_grant::FLOW_INSTALL_GRANTS_FEATURE]);
        }
        let reply = self
            .state
            .transport
            .management("claustrum", "secret.request_flow_approval", request)
            .map_err(|error| vault_statement_error(error, connect_ref.is_some(), None))?;
        if crate::flow_grant::is_grant_reply(&reply) {
            if !grants {
                tracing::warn!("vault sent a flow grant that was not asked for");
                return Err(grant_card_unsupported(None));
            }
            let machine_id = self
                .machine_id
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone()
                .ok_or_else(|| {
                    ConsentError::Unavailable(
                        "this computer's machine ID is not known yet, so the vault's grant can't be checked"
                            .into(),
                    )
                })?;
            let ask = crate::flow_grant::GrantAsk {
                flow,
                machine_id: &machine_id,
                secret,
                name,
                credential: (field == "credential").then_some(key),
                provider: (field == "provider").then_some(key),
            };
            let checked = crate::flow_grant::read(&reply, &ask).map_err(|reason| {
                tracing::warn!(%reason, "vault flow grant does not match the request");
                ConsentError::Secret {
                    code: "secret_statement_mismatch".into(),
                    retryable: false,
                    vault_message: Some(format!("its grant does not match this install: {reason}")),
                    vault_detail: None,
                }
            })?;
            return Ok(PreparedStatement {
                request_id: checked.request_id,
                carried: CarriedApproval::Grant {
                    grant: checked.grant,
                },
                expires_at_ms: checked.deliver_until_ms,
                requires_entry_card: false,
                requires_fleet_statement_card: false,
                fleet_key: Some(crate::flow_install_keys::Key {
                    kind: crate::flow_install_keys::Kind::Grant,
                    name: name.into(),
                }),
            });
        }
        let statement_b64url = reply["statement_b64url"].as_str();
        let statement = statement_b64url.and_then(decode_flow_statement);
        let kind = statement
            .as_ref()
            .and_then(|statement| statement["v"].as_str());
        let warn_unreadable = || {
            tracing::warn!(
                v = kind.unwrap_or_default(),
                status = reply["status"].as_str().unwrap_or_default(),
                "unreadable vault flow statement reply"
            );
        };
        let malformed = || {
            warn_unreadable();
            if field == "provider" && connect_ref.is_none() {
                ConsentError::Secret {
                    code: reply["code"]
                        .as_str()
                        .filter(|code| !code.is_empty())
                        .unwrap_or("secret_vault_choice_required")
                        .into(),
                    retryable: false,
                    vault_message: None,
                    vault_detail: None,
                }
            } else {
                ConsentError::Unavailable("vault returned an unreadable flow statement".into())
            }
        };
        // `secret.request_flow_approval` refuses in the reply body,
        // `{"error": {"code", "class"?, "message"?, "detail"?}}`; only the bus
        // refuses with a wire refusal, before the vault sees the request.
        // Both are read the same way, for connect and other requests alike.
        if statement_b64url.is_none()
            && let Some(error) = reply.get("error")
        {
            let code = error["code"]
                .as_str()
                .filter(|code| !code.is_empty())
                .ok_or_else(malformed)?
                .to_owned();
            let message = error["message"].as_str().unwrap_or_default().to_owned();
            let failure = match error.get("detail") {
                Some(detail) => WireError::RefusedDetails {
                    code,
                    message,
                    detail: detail.clone(),
                },
                None => WireError::Refused { code, message },
            };
            return Err(vault_statement_error(
                failure,
                connect_ref.is_some(),
                error["class"].as_str(),
            ));
        }
        if reply["status"] != "approval_required" {
            return Err(malformed());
        }
        let request_id = reply["request_id"].as_str().ok_or_else(malformed)?;
        let statement_b64url = statement_b64url.ok_or_else(malformed)?;
        let expires_at_ms = reply["expires_at_ms"].as_i64().ok_or_else(malformed)?;
        let statement = statement.as_ref().ok_or_else(malformed)?;
        if let Some(reason) = crate::flow_grant::unreachable_port(&statement["use"]) {
            tracing::warn!(%reason, "vault flow statement names a port");
            return Err(ConsentError::Secret {
                code: "secret_statement_mismatch".into(),
                retryable: false,
                vault_message: Some(reason),
                vault_detail: None,
            });
        }
        let fleet_entry = fleet_entry_statement(kind);
        let mode_matches = if fleet_entry {
            statement["mode"] == "fleet"
        } else if matches!(kind, Some(CONNECT_STATEMENT_V1 | CREDENTIAL_STATEMENT_V1)) {
            statement.get("mode").is_none()
        } else {
            true
        };
        let credential_kind = matches!(
            kind,
            Some(CREDENTIAL_STATEMENT_V1 | CREDENTIAL_STATEMENT_V2)
        );
        let credential_matches = || {
            let credential = &statement["credential"];
            credential["id"].as_str().is_some_and(|id| {
                if field == "credential" {
                    id == key
                } else {
                    !id.is_empty()
                }
            }) && credential["name"] == name
                && provider_statement_use_matches(&statement["use"], secret)
        };
        let selector_matches = if let Some(reference) = connect_ref {
            match kind {
                Some(CONNECT_STATEMENT_V1 | CONNECT_STATEMENT_V2) => {
                    statement["connect"]["connect_ref"] == reference
                        && statement["connect"]["provider"] == key
                        && statement["connect"]["name"] == key
                        && statement
                            .get("use")
                            .is_none_or(|scope| provider_statement_use_matches(scope, secret))
                }
                _ => credential_kind && credential_matches(),
            }
        } else if field != "name" && credential_kind {
            credential_matches()
        } else {
            if !legacy_flow_statement(kind)
                || !statement["flow"].is_object()
                || !statement["request_id"].is_string()
            {
                return Err(malformed());
            }
            true
        };
        if !selector_matches
            || !mode_matches
            || statement["flow"] != *flow
            || statement["request_id"] != request_id
        {
            warn_unreadable();
            return Err(ConsentError::Secret {
                code: "secret_statement_mismatch".into(),
                retryable: false,
                vault_message: None,
                vault_detail: None,
            });
        }
        Ok(PreparedStatement {
            request_id: request_id.into(),
            carried: CarriedApproval::Statement {
                statement_b64url: statement_b64url.into(),
            },
            expires_at_ms,
            requires_entry_card: !legacy_flow_statement(kind),
            requires_fleet_statement_card: fleet_entry,
            fleet_key: fleet_entry.then(|| crate::flow_install_keys::Key {
                kind: if credential_kind {
                    crate::flow_install_keys::Kind::Credential
                } else {
                    crate::flow_install_keys::Kind::Connect
                },
                name: name.into(),
            }),
        })
    }

    fn file_install(
        &self,
        provider: &str,
        request: &Value,
        _local_card: &InstallCard,
    ) -> Result<String, WireError> {
        // A stored request may be resent after the provider's capabilities
        // change. Check the original bytes without re-encoding them.
        let secrets = request["flow_install"]["secrets"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let has_grants = secrets.iter().any(|secret| secret.get("grant").is_some());
        let has_statements = secrets
            .iter()
            .any(|secret| secret.get("statement_b64url").is_some());
        let mut entry_statements = false;
        let mut fleet_statements = false;
        for secret in secrets
            .iter()
            .filter(|secret| secret.get("grant").is_none())
        {
            let statement = secret["statement_b64url"]
                .as_str()
                .and_then(decode_flow_statement);
            let kind = statement.as_ref().and_then(|s| s["v"].as_str());
            entry_statements |= !legacy_flow_statement(kind);
            fleet_statements |= fleet_entry_statement(kind);
        }
        if fleet_statements && !self.supports_fleet_statement_cards(provider) {
            return Err(WireError::Refused {
                code: SECRET_CARD_UNSUPPORTED.into(),
                message: FLEET_STATEMENT_CARD_UNSUPPORTED_MESSAGE.into(),
            });
        }
        // Approvals shows a card mixing grants and statements only to devices
        // that can read both, so such a card needs entry-statement support too.
        let needs_entry_statements = entry_statements || (has_grants && has_statements);
        if (needs_entry_statements && !self.supports_entry_statement_cards(provider))
            || (has_grants && !self.supports_flow_install_grants(provider))
        {
            return Err(WireError::Refused {
                code: SECRET_CARD_UNSUPPORTED.into(),
                message: SECRET_CARD_UNSUPPORTED_MESSAGE.into(),
            });
        }
        // The caller has persisted the sending mark, so even a lost reply
        // can wake the reader and be reconciled against that exact attempt.
        self.raised();
        let reply =
            self.state
                .transport
                .management(provider, "consent.request", request.clone())?;
        reply["elicitation_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| WireError::Unreadable("install card reply has no elicitation id".into()))
    }

    fn answers_read(&self, path: &DecisionPath) -> bool {
        let read = || {
            self.state
                .read
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(path)
        };
        if read() {
            return true;
        }
        // The poller reads a path of this set even if no card is open there,
        // and until that succeeds. So it needs only one wake.
        let ordered = self
            .state
            .retries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(path.clone());
        if ordered {
            self.raised();
        }
        // A read can have ended since the first look, and the sink is told of
        // that only once.
        read()
    }

    fn attach(&self, sink: Arc<dyn DecisionSink>) {
        *self.state.sink.lock().unwrap_or_else(|p| p.into_inner()) = Some(sink);
        self.state
            .read
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        self.watch_modules();
        // With no open card nothing is started: no thread, no timer and no
        // page read. The first raised card starts the poller. A store error
        // starts it too, so the inventory is read again later.
        let open = decision_paths(&self.state).and_then(|paths| open_paths(&self.state, &paths));
        let idle = open.as_ref().is_ok_and(Vec::is_empty) && !page_owed(&self.state);
        *self
            .state
            .unchecked
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = open.unwrap_or_default().into_iter().collect();
        self.state.raised();
        if !idle {
            self.start_polling();
        }
    }

    fn card_settled(&self) {
        // Keep asking on a timer until this process has evidence that the
        // publisher sends pointers. Signals received before the poller's next
        // pass share that reread through its existing wake counter.
        self.state.card_settled_seen.store(true, Ordering::Release);
        self.state.raised();
    }

    fn card_settled_on(&self, path: DecisionPath) {
        self.state
            .settled_paths
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(path);
        self.card_settled();
        self.start_polling();
    }

    fn card_notices_lost(&self) {
        // Wake the poller out of its long wait, but only once for each loss: a
        // bus that stays away must not start the short waits again and again.
        if self.state.card_settled_seen.swap(false, Ordering::AcqRel) {
            self.state.raised();
        }
    }
}

impl CoreConsent {
    fn watch_modules(&self) {
        if self.state.watching.swap(true, Ordering::AcqRel) {
            return;
        }
        let state = Arc::downgrade(&self.state);
        let polling = self.polling;
        self.state.transport.on_catalog_change(Arc::new(move || {
            // The poller starts with the first open card.
            if let Some(state) = state.upgrade()
                && (!polling || state.poll_started.load(Ordering::Acquire))
            {
                state.modules_changed();
            }
        }));
    }

    fn start_polling(&self) {
        // Without a sink there is no inventory to read; attaching one starts
        // the poller when it has cards.
        let attached = self
            .state
            .sink
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some();
        if !self.polling || !attached || self.state.poll_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let state = self.state.clone();
        let failed = self.state.clone();
        let panicked = move |why: &str| {
            let sink = failed
                .sink
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            if let Some(sink) = sink {
                sink.reader_panicked(why);
            }
        };
        crate::guarded::spawn("consent-answers", panicked, move || {
            let mut delays = PollDelays::default();
            loop {
                let (seen, stopped) = *state.wake.lock().unwrap_or_else(|p| p.into_inner());
                if stopped {
                    break;
                }
                // One read of the paths serves the whole round. A card on a new
                // path starts another round, because raising it wakes this one.
                let paths = decision_paths(&state);
                let nothing_open = paths
                    .as_ref()
                    .is_ok_and(|paths| matches!(poll_allowed(&state, paths), Ok(false)));
                if nothing_open {
                    // No timer and no page read while no card is open. A card
                    // raised between the inventory read and this wait changes
                    // the epoch.
                    let wake = state.wake.lock().unwrap_or_else(|p| p.into_inner());
                    if wake.0 == seen {
                        state.idle.store(true, Ordering::Release);
                        state
                            .unchecked
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .clear();
                    }
                    let wake = state
                        .cond
                        .wait_while(wake, |w| w.0 == seen && !w.1)
                        .unwrap_or_else(|p| p.into_inner());
                    state.idle.store(false, Ordering::Release);
                    drop(wake);
                    delays = PollDelays::default();
                    continue;
                }
                let polled = paths.and_then(|paths| {
                    poll(&state, &paths)?;
                    open_paths(&state, &paths)
                });
                let read = match polled {
                    Ok(open) if open.is_empty() && !page_owed(&state) => continue,
                    Ok(_) => state
                        .retries
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .is_empty(),
                    Err(error) => {
                        tracing::warn!(%error, "consent polling failed; retrying without acknowledging answers");
                        false
                    }
                };
                let notices = state.card_settled_seen.load(Ordering::Acquire);
                if state.wait(seen, delays.next(read, notices)) {
                    delays = PollDelays::default();
                }
            }
        })
        .expect("failed to spawn thread");
    }
}

impl Drop for CoreConsent {
    fn drop(&mut self) {
        self.state.wake.lock().unwrap_or_else(|p| p.into_inner()).1 = true;
        self.state.cond.notify_all();
    }
}

#[cfg(test)]
#[path = "core_consent_tests.rs"]
mod polling_tests;

#[cfg(test)]
#[path = "flow_install_grants_vectors_tests.rs"]
mod flow_install_grants_vectors_tests;

#[cfg(test)]
#[path = "flow_statement_v2_tests.rs"]
mod flow_statement_v2_tests;
