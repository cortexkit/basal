//! Durable module-event fan-out and a bounded, oldest-first queue per flow.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use basal_proto::JsonText;
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use crate::{Admission, CoreError, Manifest, Result, Runtime, admission, install};

mod cache;
pub(crate) mod restore;
pub(crate) use cache::{ParsedManifests, SubscriptionDiagnostics};

#[cfg(test)]
#[path = "events_tests.rs"]
mod tests;

/// Two minutes of waiting work at the default limit of 60 runs per minute.
/// Historical notices cannot create an unbounded queue on the first pull.
pub const BACKLOG_BOUND: usize = 120;
/// Seven days of receipt history plus one day for delays in the runtime's
/// hourly retention sweep; run inbox keys and tombstones outlive this history.
pub const RECEIPT_RETENTION_MS: i64 = 8 * 24 * 60 * 60 * 1000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Notice {
    pub subject: String,
    pub event_key: String,
    pub digest: String,
    pub headers: BTreeMap<String, String>,
    /// JetStream's stored publish time, never a publisher-supplied header.
    /// Older journaled triggers have no timestamp and still replay their body.
    #[serde(default)]
    pub published_at_ms: i64,
}

// EventDeclaration currently has no flow-targeting field. Keep the known
// flow-targeted event contracts here so ingress, fan-out and body replay use
// the same rule without inventing a declaration wire field.
const FLOW_TARGETED_EVENTS: &[(&str, &str)] = &[("prefrontal", "digest_delivered")];

impl Notice {
    pub fn target_flow(&self) -> Result<Option<&str>> {
        let (module, name, _) = self.identity()?;
        if !FLOW_TARGETED_EVENTS
            .iter()
            .any(|(provider, event)| module == *provider && name == *event)
        {
            return Ok(None);
        }
        self.headers
            .get("flow_id")
            .map(String::as_str)
            .filter(|flow| !flow.is_empty())
            .map(Some)
            .ok_or_else(|| CoreError::Invalid("flow-targeted event lacks flow_id header".into()))
    }

    /// Parse the subject before selecting the fetch key from transport headers.
    /// Key validation belongs to `identity`, after the key has been selected.
    pub fn subject_identity(&self) -> Result<(&str, &str, u32)> {
        parse_subject_identity(&self.subject)
    }

    pub fn identity(&self) -> Result<(&str, &str, u32)> {
        let (module, name, version) = self.subject_identity()?;
        let lifecycle_key = module == "basal"
            && version == 1
            && crate::template_events::EVENTS.contains(&name)
            && self
                .headers
                .get("flow_id")
                .zip(self.headers.get("seq"))
                .is_some_and(|(flow, seq)| {
                    !flow.is_empty()
                        && !flow.contains(':')
                        && seq
                            .parse::<i64>()
                            .ok()
                            .is_some_and(|n| n > 0 && seq == &n.to_string())
                        && self.event_key == format!("{flow}:{seq}")
                });
        // Other modules choose their own key shapes (Plexus uses a SHA-256
        // hex digest, the harness `<session_ref>:<event>:<seq>`). Basal only
        // stores the key, dedupes on it and passes it back to the module's
        // `events_get`, so it accepts any bounded printable-ASCII key.
        if !lifecycle_key && !valid_event_key(&self.event_key) {
            return Err(CoreError::Invalid("invalid event key".into()));
        }
        Ok((module, name, version))
    }

    pub fn trigger_id(&self) -> String {
        format!("event:{}:{}", self.subject, self.event_key)
    }

    pub fn trigger(&self) -> Result<JsonText> {
        JsonText::new(serde_json::json!({"event_notice": self}).to_string())
            .map_err(|e| CoreError::Invalid(e.to_string()))
    }
}

/// Parse the event identity directly from a bus subject, without constructing
/// a notice or validating its transport headers.
/// Longest event key basal accepts. It bounds the receipt row and trigger id.
const MAX_EVENT_KEY_BYTES: usize = 256;

/// A non-empty key of printable ASCII with no spaces, at most
/// `MAX_EVENT_KEY_BYTES` long.
fn valid_event_key(key: &str) -> bool {
    !key.is_empty() && key.len() <= MAX_EVENT_KEY_BYTES && key.bytes().all(|b| b.is_ascii_graphic())
}

pub fn parse_subject_identity(subject: &str) -> Result<(&str, &str, u32)> {
    let parsed = parse_subject(subject)?;
    // The naming parser owns its strings; borrow identity from the original
    // subject for notice matching without duplicating subject or reader parsing.
    let module_start = subject
        .split('.')
        .take(3)
        .map(|p| p.len() + 1)
        .sum::<usize>();
    let name_start = module_start + parsed.module.len() + 1;
    Ok((
        &subject[module_start..module_start + parsed.module.len()],
        &subject[name_start..name_start + parsed.event.len()],
        parsed.version,
    ))
}

/// Validate both event forms with the fleet's canonical naming rules.
pub fn parse_subject(subject: &str) -> Result<cortexkit_bus_naming::EventSubject> {
    let invalid = |reason| CoreError::Invalid(format!("invalid event subject: {reason}"));
    let account = subject.split('.').nth(1).unwrap_or_default();
    cortexkit_bus_naming::AccountNames::derive(account)
        .and_then(|names| names.parse_event_subject(subject))
        .map_err(|error| invalid(error.to_string()))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    pub skipped_before_install: usize,
    pub filtered_out: usize,
    pub stale_dropped: usize,
    pub matched: usize,
    pub admitted: usize,
    pub duplicate: usize,
    pub queued: usize,
    pub overflow: usize,
}

#[derive(PartialEq, Eq)]
pub(crate) enum HeaderMatch {
    Unrelated,
    Filtered,
    Accepted,
}

fn header_matches(key: &str, pattern: &str, value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    let (pattern, value) = (pattern.as_bytes(), value.as_bytes());
    let equal = |a: u8, b: u8| {
        if key == "repo" {
            a.eq_ignore_ascii_case(&b)
        } else {
            a == b
        }
    };
    let (mut p, mut v, mut star) = (0, 0, None);
    while v < value.len() {
        if p < pattern.len() && pattern[p] == b'*' {
            star = Some((p, v));
            p += 1;
        } else if p < pattern.len() && equal(pattern[p], value[v]) {
            p += 1;
            v += 1;
        } else if let Some((start, consumed)) = star {
            v = consumed + 1;
            star = Some((start, v));
            p = start + 1;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}

pub(crate) fn effective_manifest(
    conn: &rusqlite::Connection,
    cache: &ParsedManifests,
    approved: &install::Approved,
    flow: &str,
) -> Result<Arc<Manifest>> {
    let manifest = cache.parse(flow, approved)?;
    complete_manifest(conn, manifest, flow)
}

/// The effective manifest of a flow whose approved manifest declares an event
/// trigger, or `None` without one. Template values only fill slots inside
/// declared events and never add one, so a flow without them cannot match any
/// event and is skipped before its owner and parameter values are read.
pub(crate) fn event_manifest(
    conn: &rusqlite::Connection,
    cache: &ParsedManifests,
    approved: &install::Approved,
    flow: &str,
) -> Result<Option<Arc<Manifest>>> {
    let manifest = cache.parse(flow, approved)?;
    if manifest.trigger.events.as_ref().is_none_or(Vec::is_empty) {
        return Ok(None);
    }
    complete_manifest(conn, manifest, flow).map(Some)
}

fn complete_manifest(
    conn: &rusqlite::Connection,
    mut manifest: Arc<Manifest>,
    flow: &str,
) -> Result<Arc<Manifest>> {
    if manifest
        .event_match_patterns()
        .any(|pattern| pattern == "$self")
    {
        let owner: Option<String> = conn
            .prepare_cached("SELECT owner FROM flows WHERE flow_id=?1")?
            .query_row([flow], |row| row.get::<_, Option<String>>(0))
            .optional()?
            .flatten();
        if let Some(owner) = owner.as_deref().and_then(install::owner_agent) {
            crate::authorize::resolve_self(Arc::make_mut(&mut manifest), owner);
        }
    }
    if manifest.params.is_some() {
        // A parameterised flow keeps its values in one of three places: a
        // template instance, a catalog copy ensured with declared defaults,
        // or a package copy ensured the same way. Reading only template
        // instances made every copy's event admission fail.
        let text: Option<String> = conn
            .prepare_cached(
                "SELECT COALESCE(
                    (SELECT params FROM template_instances WHERE flow_id=?1),
                    (SELECT params FROM catalog_copies WHERE flow_id=?1),
                    (SELECT params FROM flows WHERE flow_id=?1))",
            )?
            .query_row([flow], |r| r.get(0))?;
        let text = text.ok_or_else(|| {
            CoreError::Invalid(format!("flow {flow} has parameters but no stored values"))
        })?;
        let values = serde_json::from_str(&text).map_err(|e| CoreError::Corrupt(e.to_string()))?;
        crate::templates::effective(Arc::make_mut(&mut manifest), &values);
    }
    Ok(manifest)
}

pub(crate) fn matches(manifest: &Manifest, notice: &Notice, flow_id: &str) -> Result<HeaderMatch> {
    if parse_subject(&notice.subject)?.reader.is_some() {
        return Ok(HeaderMatch::Unrelated);
    }
    if notice
        .target_flow()?
        .is_some_and(|target| target != flow_id)
    {
        return Ok(HeaderMatch::Unrelated);
    }
    let (module, name, version) = notice.identity()?;
    let Some(event) = manifest
        .trigger
        .events
        .iter()
        .flatten()
        .find(|e| e.module == module && e.name == name && e.version == version)
    else {
        return Ok(HeaderMatch::Unrelated);
    };
    Ok(
        if event.header_match.iter().all(|(key, pattern)| {
            notice
                .headers
                .get(key)
                .is_some_and(|value| header_matches(key, pattern, value))
        }) {
            HeaderMatch::Accepted
        } else {
            HeaderMatch::Filtered
        },
    )
}

pub(crate) fn stale(manifest: &Manifest, notice: &Notice, now: i64) -> Result<bool> {
    // Zero means unknown, not ancient. The separate first-approval cutoff
    // still rejects such notices; an age limit cannot prove they are stale.
    if notice.published_at_ms == 0 {
        return Ok(false);
    }
    let (module, name, version) = notice.identity()?;
    Ok(manifest.trigger.events.iter().flatten().any(|event| {
        event.module == module
            && event.name == name
            && event.version == version
            && event
                .max_age
                .as_deref()
                .and_then(crate::manifest::duration_ms)
                .is_some_and(|max_age| now.saturating_sub(notice.published_at_ms) > max_age)
    }))
}

pub(crate) fn count_stale_drop(tx: &Transaction, flow: &str) -> Result<()> {
    tx.execute("INSERT INTO event_flow_health(flow_id,stale_dropped) VALUES (?1,1) ON CONFLICT(flow_id) DO UPDATE SET stale_dropped=stale_dropped+1", [flow])?;
    Ok(())
}

fn receipt(tx: &Transaction, flow: &str, notice: &Notice, state: &str, now: i64) -> Result<()> {
    tx.execute("INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at) VALUES (?1,?2,?3,?4,?5,?6)",
        params![flow, notice.subject, notice.event_key, serde_json::to_string(notice).map_err(|e| CoreError::Invalid(e.to_string()))?, state, now])?;
    Ok(())
}

/// Refuses every event that waits for `flow`. Whoever opens a flow again that
/// had ended calls this in the same transaction: what waited belongs to the
/// time before the end, and the drain can't tell it from an event for the flow
/// as it is now.
pub(crate) fn refuse_waiting(tx: &Transaction, flow: &str) -> Result<()> {
    tx.execute(
        "UPDATE event_receipts SET state='refused' WHERE flow_id=?1 AND state='backlog'",
        [flow],
    )?;
    Ok(())
}

/// Puts a first approval that was stored while the clock ran ahead at the start
/// of this batch. The flow is approved, so the true time has passed, and once
/// the clock reached the wrong one, every event published before it would count
/// as older than the flow.
pub(crate) fn repair_first_approval(
    tx: &Transaction,
    flows: &[(String, Option<i64>)],
    notices: &[Notice],
    now: i64,
) -> Result<()> {
    let earliest = notices
        .iter()
        .map(|notice| notice.published_at_ms)
        .filter(|published| *published > 0)
        .min()
        .map_or(now, |published| published.min(now));
    for (flow, first) in flows {
        if first.is_some_and(|first| crate::clock::put_back_since(first, now)) {
            tx.execute(
                "UPDATE flows SET first_approved_at=?2 WHERE flow_id=?1",
                params![flow, earliest],
            )?;
        }
    }
    Ok(())
}

pub(crate) fn after_first_approval(
    tx: &Transaction,
    flow: &str,
    notice: &Notice,
    first_approved: Option<i64>,
    now: i64,
    live: bool,
) -> Result<bool> {
    let undated = notice.published_at_ms == 0;
    let after_restore = match restore::floor(tx, &restore::key(flow))? {
        Some(floor) if live && !undated && floor > now => {
            // This notice exposed the bad clock. Later notices must pass the
            // new floor; the usual receipt check still deduplicates this one.
            crate::restore_at_rest::event_floor::correct_live(tx, flow, floor, now)?;
            true
        }
        Some(floor) => !undated && notice.published_at_ms > floor,
        None => true,
    };
    // An approval time from before the clock was put back says nothing about
    // this event. One without a publishing time stays refused, as for any other
    // flow.
    if after_restore
        && first_approved.is_some_and(|first| {
            notice.published_at_ms >= first
                || (crate::clock::put_back_since(first, now) && !undated)
        })
    {
        return Ok(true);
    }
    tx.execute("INSERT INTO event_flow_health(flow_id,skipped_before_install) VALUES (?1,1) ON CONFLICT(flow_id) DO UPDATE SET skipped_before_install=skipped_before_install+1", [flow])?;
    Ok(false)
}

// For a waiting Catalog flow, the pin describes which notices to queue. It
// cannot be used to admit those notices or to select a different source.
pub(crate) fn subscription(
    conn: &rusqlite::Connection,
    flow: &str,
    waiting: bool,
) -> Result<Option<install::Approved>> {
    if waiting {
        Ok(crate::standing::approval_for_restore_review(conn, flow)?.map(|(_, pin)| pin))
    } else {
        install::approved(conn, flow)
    }
}

pub(crate) fn offer_with(
    tx: &Transaction,
    flow: &str,
    notice: &Notice,
    ctx: &admission::AdmitContext,
    report: &mut Report,
    admit: impl FnOnce(JsonText) -> Result<Admission>,
) -> Result<()> {
    if install::is_disabled(tx, flow)? {
        return Ok(());
    }
    report.matched += 1;
    let known: bool = tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM event_receipts WHERE flow_id=?1 AND subject=?2 AND event_key=?3)")?.query_row(
        params![flow, notice.subject, notice.event_key], |r| r.get(0))?;
    if known {
        report.duplicate += 1;
        return Ok(());
    }
    // Queued behind a waiting notice, this one would run after all if the
    // expired instance is renewed.
    if crate::templates::expired(tx, flow, ctx.now_ms)? {
        return Ok(());
    }
    // Existing waiting notices must not be overtaken by a newer arrival.
    let queued: usize = tx
        .prepare_cached("SELECT COUNT(*) FROM event_receipts WHERE flow_id=?1 AND state='backlog'")?
        .query_row([flow], |r| crate::store::read_unsigned(r, 0))?;
    let outcome = if queued == 0 {
        admit(notice.trigger()?)?
    } else {
        // A sustained flood keeps the queue full. Only then does an arrival
        // count towards the auto-disable policy: while the queue still takes
        // it, it is part of a burst that basal is working off.
        if queued >= BACKLOG_BOUND
            && !crate::restore_at_rest::home_wait::blocks_execution(tx, flow)?
        {
            crate::rate::check(tx, flow, crate::rate::Kind::Run, ctx.now_ms, &ctx.rate)?;
        }
        Admission::RateLimited
    };
    match outcome {
        Admission::Admitted { .. } => {
            receipt(tx, flow, notice, "admitted", ctx.now_ms)?;
            report.admitted += 1;
        }
        Admission::Duplicate { .. }
        | Admission::Tombstoned { .. }
        | Admission::ExchangedEventDuplicate => report.duplicate += 1,
        Admission::RateLimited
        | Admission::Draining
        | Admission::StateBusy
        | Admission::Frozen
        | Admission::RestorePending => {
            if queued < BACKLOG_BOUND {
                receipt(tx, flow, notice, "backlog", ctx.now_ms)?;
                report.queued += 1;
            } else {
                receipt(tx, flow, notice, "refused", ctx.now_ms)?;
                tx.execute("INSERT INTO event_flow_health(flow_id,overflow,last_overflow_at) VALUES (?1,1,?2) ON CONFLICT(flow_id) DO UPDATE SET overflow=overflow+1,last_overflow_at=excluded.last_overflow_at", params![flow, ctx.now_ms])?;
                report.overflow += 1;
            }
        }
        Admission::Disabled | Admission::NotApproved => {}
    }
    Ok(())
}

impl Runtime {
    /// Whether an enabled, approved flow recently subscribed to this event identity.
    /// This short-lived advisory answer controls diagnostic log severity only;
    /// admission always reads the current approval and flow state.
    pub fn has_enabled_event_subscription(&self, module: &str, name: &str) -> Result<bool> {
        self.has_enabled_event_subscription_at(module, name, Instant::now())
    }

    fn has_enabled_event_subscription_at(
        &self,
        module: &str,
        name: &str,
        now: Instant,
    ) -> Result<bool> {
        let store = self.store();
        let key = (module.to_owned(), name.to_owned());
        if let Some(subscribed) = store.event_subscriptions.get(&key, now) {
            return Ok(subscribed);
        }
        store.read(|conn| {
            let subscribed = self.query_event_subscription(conn, module, name)?;
            store.event_subscriptions.remember(key, now, subscribed);
            Ok(subscribed)
        })
    }

    fn query_event_subscription(
        &self,
        conn: &rusqlite::Connection,
        module: &str,
        name: &str,
    ) -> Result<bool> {
        let store = self.store();
        let subscribers = store.event_subscriptions.subscribers(store, conn)?;
        if subscribers.has(module, name) {
            return Ok(true);
        }
        // Like admission, one flow whose approval or manifest cannot be read
        // is skipped instead of failing the lookup. Otherwise every
        // unsubscribed inline event would look relevant and warn.
        for (flow, error) in &subscribers.unreadable {
            if store.event_subscriptions.first_skip(flow) {
                tracing::warn!(target: "events", flow_id = %flow, %error, "skipping flow whose event subscriptions cannot be read");
            }
        }
        Ok(false)
    }

    /// Fan-out admission commits before broker acknowledgement.
    pub fn admit_events(&self, notices: &[Notice]) -> Result<Report> {
        self.staged_admit_events(notices)
    }

    /// Drain a bounded batch through the log-backed admission gate.
    pub fn drain_event_backlog(&self) -> Result<usize> {
        self.staged_drain_event_backlog()
    }
}

// Names the index so that the planner reads the oldest receipts and stops after
// one batch, rather than sorting all expired ones each time.
const EXPIRED_RECEIPTS: &str =
    "SELECT rowid FROM event_receipts INDEXED BY event_receipts_retention
     WHERE state<>'backlog' AND received_at<=?1 ORDER BY received_at,rowid LIMIT 128";

/// Bounded receipt pruning; admitted runs and permanent trigger tombstones
/// remain the deduplication authority after receipt history expires.
pub fn prune_receipts(tx: &Transaction, now: i64) -> Result<usize> {
    Ok(tx.execute(
        &format!("DELETE FROM event_receipts WHERE rowid IN ({EXPIRED_RECEIPTS})"),
        [now.saturating_sub(RECEIPT_RETENTION_MS)],
    )?)
}

/// A run's saved body-fetch row: the body once fetched, the attempt count,
/// the next retry time, and the last refusal while fetching it.
type SavedBody = (Option<Vec<u8>>, i64, Option<i64>, Option<String>);

/// Outcome before any script instruction executes. Retry times are durable,
/// so an unavailable source never turns a pending run into a busy-loop.
pub(crate) enum Preamble {
    Ready(JsonText),
    Retry,
    Failed { kind: String, detail: String },
}

// A boolean error.retryable wins over both lists, including future provider codes.
// Without it, these refusals describe invalid arguments, visibility or approval
// boundaries, or permanent tool-provider contract refusals; a transport cause
// must not turn them into retries.
const FINAL_BODY_REFUSALS: &[&str] = &[
    "event_not_visible",
    "event_name_mismatch",
    "events_get_carrier_refused",
    "flow_audience_mismatch",
    "flow_audience_excludes_repository",
    "flow_unknown",
    "flow_not_approved",
    "flow_audience_conflict",
    cortexkit_role_tool_provider::errors::INVALID_REQUEST,
    cortexkit_role_tool_provider::errors::TOOL_DISABLED,
    cortexkit_role_tool_provider::errors::TOOL_SCHEMA_CHANGED,
    cortexkit_role_tool_provider::errors::TOOL_SEMANTICS_CHANGED,
    cortexkit_role_tool_provider::errors::TOOL_UNAVAILABLE,
    cortexkit_role_tool_provider::errors::CAPABILITY_NOT_ADMITTED,
    cortexkit_role_tool_provider::errors::UNKNOWN_TOOL,
    cortexkit_role_tool_provider::errors::UNKNOWN_USER_COMMAND,
    cortexkit_role_tool_provider::errors::USER_COMMAND_NOT_ADMITTED,
    cortexkit_role_tool_provider::errors::CALL_MODE_UNSUPPORTED,
    cortexkit_role_tool_provider::errors::WITHDRAW_NOT_PERMITTED,
    cortexkit_role_tool_provider::errors::WITHDRAW_CARRIER_REQUIRED,
    cortexkit_role_tool_provider::errors::WITHDRAW_CARRIER_MISMATCH,
    cortexkit_role_tool_provider::errors::WITHDRAW_SCOPE_MISMATCH,
    "principal_denied",
];

// A boolean error.retryable wins here too. These supplement the shared route
// classifier for events_get, which is a pure query and safe to repeat.
const TRANSIENT_BODY_REFUSALS: &[&str] = &[
    // Audience lookup can fail during core deploys, including malformed replies.
    "flow_audience_unavailable",
    // The provider could not read its store; a later read may recover.
    "store_failure",
    // Capacity may recover; the provider's retry_after_ms sets a retry floor.
    "resource_exhausted",
    // Daemon readiness refusals can also arrive inside completed provider replies.
    "module_warming",
    "module_reloading",
    // Plexus replicates event records to each computer after publishing the
    // notice; a later read succeeds once the record arrives here.
    "event_not_yet_available",
];

fn provider_refusal_code(reply: &serde_json::Value) -> &str {
    reply["error"]["code"]
        .as_str()
        .or_else(|| reply["code"].as_str())
        .unwrap_or("events_get_refused")
}

fn transient_body_refusal(reply: &serde_json::Value) -> bool {
    let error = reply.get("error").unwrap_or(reply);
    if let Some(retryable) = error["retryable"].as_bool() {
        return retryable;
    }
    let code = provider_refusal_code(reply);
    if FINAL_BODY_REFUSALS.contains(&code) || code.ends_with("_invalid") {
        return false;
    }
    if cortexkit_role_tool_provider::errors::is_transient(code)
        || TRANSIENT_BODY_REFUSALS.contains(&code)
    {
        return true;
    }
    if error["transmission"].as_str() != Some("not_sent") {
        return false;
    }
    // Older providers encode the underlying route refusal as a JSON string;
    // accept structured causes and plain unavailable/timeout messages as well.
    let cause = &error["cause"];
    let decoded = cause
        .as_str()
        .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok());
    let cause = decoded.as_ref().unwrap_or(cause);
    let cause_code = cause["code"].as_str().unwrap_or_default();
    let message = cause["message"]
        .as_str()
        .or_else(|| cause.as_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    matches!(cause_code, "unavailable" | "timeout" | "timed_out")
        || cause_code.ends_with("_unavailable")
        || cause_code.ends_with("_timeout")
        || message.contains("unavailable")
        || message.contains("timeout")
        || message.contains("timed out")
}

fn mismatch(detail: impl Into<String>) -> Preamble {
    Preamble::Failed {
        kind: "event_body_mismatch".into(),
        detail: detail.into(),
    }
}

/// Only the historically documented SHA-256 prefix is normalized. Uppercase,
/// whitespace, other algorithms and malformed hexadecimal remain refused.
pub fn digest_hex(digest: &str) -> Option<&str> {
    let hex = digest.strip_prefix("sha256:").unwrap_or(digest);
    (hex.len() == 64
        && hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then_some(hex)
}

pub fn verify_body(
    notice: &Notice,
    reply: &serde_json::Value,
) -> std::result::Result<Vec<u8>, &'static str> {
    use sha2::{Digest, Sha256};
    let result = reply.get("result").unwrap_or(reply);
    let body = result["body"].as_str().ok_or("event_body_mismatch")?;
    let supplied = result["digest"]
        .as_str()
        .filter(|d| !d.starts_with("sha256:"))
        .and_then(digest_hex)
        .ok_or("event_body_mismatch")?;
    let expected = digest_hex(&notice.digest).ok_or("event_body_mismatch")?;
    let hash = format!("{:x}", Sha256::digest(body.as_bytes()));
    if hash != expected || supplied != expected {
        return Err("event_body_mismatch");
    }
    let (_, name, _) = notice.identity().map_err(|_| "event_body_mismatch")?;
    if result["event_key"].as_str() != Some(&notice.event_key)
        || result["event_name"].as_str() != Some(name)
    {
        return Err("event_body_mismatch");
    }
    serde_json::from_str::<serde_json::Value>(body).map_err(|_| "event_body_mismatch")?;
    Ok(body.as_bytes().to_vec())
}

fn script_trigger(notice: &Notice, body: &[u8]) -> Result<JsonText> {
    let (module, name, version) = notice.identity()?;
    let body: serde_json::Value =
        serde_json::from_slice(body).map_err(|e| CoreError::Corrupt(e.to_string()))?;
    JsonText::new(
        serde_json::json!({"kind": "event", "event": {
            "module": module, "name": name, "version": version,
            "event_key": notice.event_key, "headers": notice.headers, "body": body
        }})
        .to_string(),
    )
    .map_err(|e| CoreError::Invalid(e.to_string()))
}

fn body_targets_run(notice: &Notice, body: &[u8], flow_id: &str) -> bool {
    match notice.target_flow() {
        Ok(None) => true,
        Ok(Some(target)) => {
            target == flow_id
                && serde_json::from_slice::<serde_json::Value>(body)
                    .is_ok_and(|body| body["flow_id"].as_str() == Some(flow_id))
        }
        Err(_) => false,
    }
}

impl Runtime {
    /// Whether an event's body may be asked for again. The record doesn't say
    /// how long the wait was, and the provider may have named one, so only a
    /// wait of more than an hour counts as set before the clock was put back.
    pub(crate) fn body_retry_due(&self, at: i64, now: i64) -> bool {
        const LONGEST: std::time::Duration = std::time::Duration::from_secs(60 * 60);
        crate::clock::timer_due(at, now, LONGEST.max(self.config.deferral_retry_max))
    }

    fn saved_event_body(&self, id: &str) -> Result<Option<SavedBody>> {
        self.staged_snapshot(id)
            .map(|s| {
                Ok(s.event_bodies.iter().rev().find_map(|b| match b {
                    crate::run_records::Body::EventBody {
                        body,
                        attempt,
                        retry_at,
                        refusal,
                        ..
                    } => Some((
                        body.as_ref().map(|b| b.as_bytes().to_vec()),
                        i64::try_from(*attempt).unwrap_or(i64::MAX),
                        *retry_at,
                        refusal.clone(),
                    )),
                    _ => None,
                }))
            })
            .unwrap_or(Ok(None))
    }

    fn save_staged_event_body(
        &self,
        run: &crate::Run,
        digest: &str,
        saved: SavedBody,
    ) -> Result<()> {
        let hosts = self.shared.staged_hosts.as_ref().expect("staged runtime");
        let actor = hosts
            .registry()
            .get(&run.run_id)
            .ok_or_else(|| crate::CoreError::NoSuchRun(run.run_id.clone()))?;
        actor.activate(run.generation, |a| {
            let (body, attempt, retry_at, refusal) = saved;
            a.records().append(
                run.generation,
                crate::run_records::Body::EventBody {
                    digest: digest.into(),
                    body: body
                        .map(String::from_utf8)
                        .transpose()
                        .map_err(|e| CoreError::Corrupt(e.to_string()))?,
                    attempt: u64::try_from(attempt)
                        .map_err(|_| CoreError::Corrupt("negative body attempt".into()))?,
                    retry_at,
                    refusal,
                },
            )?;
            a.records().sync_terminal()
        })
    }

    pub(crate) fn event_body_deadline_failure(&self, id: &str) -> Result<Option<(String, String)>> {
        let last = self
            .staged_read(id, |state| match state.event_bodies.last() {
                Some(crate::run_records::Body::EventBody {
                    body: None,
                    refusal,
                    ..
                }) => refusal.clone(),
                _ => None,
            })
            .flatten();
        last.map(|detail| {
            let reply: serde_json::Value =
                serde_json::from_str(&detail).map_err(|e| CoreError::Corrupt(e.to_string()))?;
            Ok((provider_refusal_code(&reply).into(), detail))
        })
        .transpose()
    }

    pub(crate) fn event_preamble(&self, run: &crate::Run, manifest: &Manifest) -> Result<Preamble> {
        use basal_host::flow_refusal::RefusalReason;
        use basal_host::{CallClass, CallRequest, Dispatched, TransportError};
        use basal_proto::{CallKind, Settlement};
        let payload: serde_json::Value = serde_json::from_str(run.trigger.as_str())
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        let Some(encoded) = payload.get("event_notice") else {
            // Synthetic dry runs already carry the script's {event:{...}}
            // value. They never resolve a live notice or bypass capture mode.
            return Ok(Preamble::Ready(run.trigger.clone()));
        };
        let notice: Notice = serde_json::from_value(encoded.clone())
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        let (module, name, version) = notice.identity()?;
        let now = self.config.clock.now_ms();
        // Asked again after the call below: the computer may sleep meanwhile.
        let deadline = || run.deadline_at.map(|at| self.run_deadline(&run.run_id, at));
        if deadline().is_some_and(|deadline| now >= deadline) {
            let (kind, detail) = self
                .event_body_deadline_failure(&run.run_id)?
                .unwrap_or_else(|| {
                    (
                        "deadline".into(),
                        "event body unavailable before run deadline".into(),
                    )
                });
            return Ok(Preamble::Failed { kind, detail });
        }
        let saved = self.saved_event_body(&run.run_id)?;
        if let Some((Some(body), _, _, _)) = &saved {
            if !body_targets_run(&notice, body, &run.flow_id) {
                return Ok(mismatch("flow-targeted body does not name the run's flow"));
            }
            return Ok(Preamble::Ready(script_trigger(&notice, body)?));
        }
        if saved
            .as_ref()
            .is_some_and(|(_, _, at, _)| at.is_some_and(|at| !self.body_retry_due(at, now)))
        {
            return Ok(Preamble::Retry);
        }
        let op = basal_host::catalog::EVENT_BODY_OP;
        if !manifest.lists_op(module, op) {
            return Ok(Preamble::Failed {
                kind: "event_body_op_not_granted".into(),
                detail: format!("{module}.{op} not granted"),
            });
        }
        let kind = CallKind::Op {
            module: module.into(),
            op: op.into(),
        };
        let last_refusal = saved
            .as_ref()
            .and_then(|(_, _, _, refusal)| refusal.clone());
        let attempt = saved.map_or(1, |(_, attempt, _, _)| attempt.saturating_add(1));
        // The preamble fetches a body before the worker has a Dispatch. Order
        // its query with Catalog cutover too, without holding the writer over
        // the fetch or recording a body attempt when no query can be made.
        let (waiting, _scope) = self.store().write(|tx| {
            let live = crate::run_store_sql::live(tx, &run.run_id)?
                .ok_or_else(|| CoreError::NoSuchRun(run.run_id.clone()))?;
            use crate::restore_at_rest::undo::denial::{RUN_DENIED, is_run_denied};
            if is_run_denied(tx, &live.run_id)? {
                return Err(CoreError::Invalid(RUN_DENIED.into()));
            }
            if crate::standing::pin_catalog_wait(tx, &live.flow_id, live.flow_version)? {
                Ok((true, None))
            } else {
                Ok((
                    false,
                    self.retain_dispatch_scope(tx, &live, u64::MAX, None)?,
                ))
            }
        })?;
        if waiting {
            self.back_off(&run.run_id, None)?;
            return Ok(Preamble::Retry);
        }
        // A durable query intent precedes the send; a crash may repeat the
        // read, but a committed body is always replayed without another call.
        {
            self.save_staged_event_body(
                run,
                &notice.digest,
                (None, attempt, None, last_refusal.clone()),
            )?;
        }
        let request = CallRequest {
            flow_version: run.flow_version,
            flow_id: run.flow_id.clone(),
            run_id: run.run_id.clone(),
            position: u64::MAX,
            kind: kind.clone(),
            args: JsonText::new(
                serde_json::json!({"event_key":notice.event_key,"event_name":name,"version":version}).to_string(),
            )
            .map_err(|e| CoreError::Invalid(e.to_string()))?,
            idempotency_key: format!("event-body:{}", run.run_id),
            attempt: u32::try_from(attempt).unwrap_or(u32::MAX),
        };
        // A catalog copy can change grants without changing versions. Use the
        // install pinned at admission for the body fetch as well as script calls.
        let route = self.run_route(&run.flow_id, run.flow_version, &run.run_id)?;
        let dispatched = match self.shared.host.provider_ready(&route, &kind) {
            Ok(()) => {
                self.shared
                    .host
                    .dispatch_classified_on_route(&request, CallClass::Query, &route)
            }
            Err(refusal) => Err(TransportError::Refused(refusal)),
        };
        let past_deadline =
            deadline().is_some_and(|deadline| self.config.clock.now_ms() >= deadline);
        let refusal = match dispatched {
            Ok(Dispatched::Completed(outcome)) => {
                let reply: serde_json::Value = match serde_json::from_str(outcome.value.as_str()) {
                    Ok(reply) => reply,
                    Err(e) => return Ok(mismatch(e.to_string())),
                };
                if outcome.settlement == Settlement::Rejected || reply.get("error").is_some() {
                    let retry_after_ms = reply.get("error").unwrap_or(&reply)["retry_after_ms"]
                        .as_u64()
                        .unwrap_or(0);
                    Some((
                        provider_refusal_code(&reply).to_owned(),
                        reply.to_string(),
                        transient_body_refusal(&reply),
                        retry_after_ms,
                    ))
                } else if past_deadline {
                    None
                } else {
                    let body = match verify_body(&notice, &reply) {
                        Ok(body) => body,
                        Err(kind) => return Ok(mismatch(kind)),
                    };
                    if !body_targets_run(&notice, &body, &run.flow_id) {
                        return Ok(mismatch("flow-targeted body does not name the run's flow"));
                    }
                    let trigger = script_trigger(&notice, &body)?;
                    {
                        self.save_staged_event_body(
                            run,
                            &notice.digest,
                            (Some(body.clone()), attempt, None, last_refusal.clone()),
                        )?;
                    }
                    return Ok(Preamble::Ready(trigger));
                }
            }
            Err(TransportError::Refused(refusal)) => {
                let code = refusal.reason.as_str();
                let message = refusal
                    .message
                    .as_deref()
                    .unwrap_or_else(|| refusal.message());
                Some((
                    code.to_owned(),
                    serde_json::json!({"code":code,"message":message,"detail":refusal.detail})
                        .to_string(),
                    refusal.readiness() || cortexkit_role_tool_provider::errors::is_transient(code),
                    refusal.retry_after_ms.unwrap_or(0),
                ))
            }
            _ => None,
        };
        let (last_refusal, retry_after_ms) = match refusal {
            Some((code, detail, retryable, retry_after_ms)) => {
                if code == RefusalReason::NoFlowScope.as_str() {
                    self.warn_missing_flow_scope(
                        &run.flow_id,
                        &run.run_id,
                        &route,
                        module,
                        op,
                        Some(name),
                    );
                } else if last_refusal.is_none() && self.mark_event_scope_warning(&run.run_id) {
                    tracing::warn!(
                        flow_id = %run.flow_id,
                        run_id = %run.run_id,
                        provider = %module,
                        event_name = %name,
                        reason = code.as_str(),
                        "event body fetch was refused"
                    );
                }
                if !retryable || past_deadline {
                    return Ok(Preamble::Failed { kind: code, detail });
                }
                (Some(detail), retry_after_ms)
            }
            None => (last_refusal, 0),
        };
        if past_deadline {
            let (kind, detail) = self
                .event_body_deadline_failure(&run.run_id)?
                .unwrap_or_else(|| {
                    (
                        "deadline".into(),
                        "event body query returned after the run deadline".into(),
                    )
                });
            return Ok(Preamble::Failed { kind, detail });
        }
        let shift = u32::try_from(attempt.saturating_sub(1))
            .unwrap_or(31)
            .min(31);
        let delay = self
            .config
            .deferral_retry
            .saturating_mul(1u32 << shift)
            .min(self.config.deferral_retry_max)
            .max(std::time::Duration::from_millis(retry_after_ms));
        let retry = self
            .config
            .clock
            .now_ms()
            .saturating_add(i64::try_from(delay.as_millis()).unwrap_or(i64::MAX))
            .min(deadline().unwrap_or(i64::MAX));
        self.save_staged_event_body(
            run,
            &notice.digest,
            (None, attempt, Some(retry), last_refusal),
        )?;
        Ok(Preamble::Retry)
    }
}
