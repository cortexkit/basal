//! Trigger admission: one run per trigger, deduplicated, and refused for
//! good once the run is pruned.
//!
//! A trigger is admitted only under its flow's approved version: the run
//! snapshots that version's script and manifest, and keeps them however
//! many versions are approved after it. A disabled flow admits nothing, and
//! each admission counts against the flow's run rate limit.

use basal_proto::JsonText;
use rusqlite::{OptionalExtension, Transaction};

use crate::error::{CoreError, Result};
use crate::ids::code_hash;
use crate::install;
use crate::manifest::Manifest;
use crate::rate::{RateLimits, Take};
use crate::restore_at_rest::home_wait;

/// What admission needs besides the trigger: the time on the runtime's
/// clock, the rate limits, and the deadline of a run whose manifest sets
/// none.
#[derive(Debug, Clone, Copy)]
pub struct AdmitContext {
    pub now_ms: i64,
    pub rate: RateLimits,
    pub default_deadline_ms: i64,
}

/// A trigger offered for admission, with the approved code it runs under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerSpec {
    pub flow_id: String,
    /// Unique per flow: an event id, or a schedule fire's due time.
    pub trigger_id: String,
    /// The trigger payload the script sees.
    pub trigger: JsonText,
    /// The approved script, snapshotted into the run.
    pub script: String,
    /// The approved manifest bytes, snapshotted into the run.
    pub manifest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Admission {
    /// A new run was created.
    Admitted { run_id: String },
    /// The trigger was admitted before; this is its run.
    Duplicate { run_id: String },
    /// The trigger's run was pruned; its tombstone refuses it again.
    Tombstoned { run_id: String },
    /// The event was admitted by a store that has since been exchanged.
    ExchangedEventDuplicate,
    /// Admission is stopped (`drain`).
    Draining,
    /// The script and manifest are not the flow's approved version.
    NotApproved,
    /// The flow is disabled.
    Disabled,
    /// The flow's run rate limit for the current window is reached; the
    /// trigger was not admitted. Callers may offer it again later, but the
    /// scheduler records it as dropped and does not retry that scheduled fire.
    RateLimited,
    /// An epoch change waits for every previously admitted run to finish.
    StateBusy,
    /// The flow's agent is moving to another computer, or has moved: the
    /// trigger waits (a schedule fire stays planned, an event waits in the
    /// backlog) until the move is aborted.
    Frozen,
    /// The restored owner's location has not been confirmed yet; the trigger waits.
    RestorePending,
}

impl std::fmt::Display for Admission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Admitted { run_id } => write!(f, "run {run_id} started"),
            Self::Duplicate { run_id } => {
                write!(f, "this trigger has already started run {run_id}")
            }
            Self::Tombstoned { run_id } => write!(
                f,
                "this trigger has already started run {run_id}, which is no longer kept"
            ),
            Self::ExchangedEventDuplicate => {
                f.write_str("this event was already admitted before the store was exchanged")
            }
            Self::Draining => f.write_str("Basal is being drained and starts no runs"),
            Self::NotApproved => f.write_str("this is not the flow's approved version"),
            Self::Disabled => f.write_str("the flow is disabled"),
            Self::RateLimited => f.write_str("the flow's run rate limit is reached"),
            Self::StateBusy => f.write_str("the flow's earlier runs must finish first"),
            Self::Frozen => f.write_str("the flow's agent is moving to another computer"),
            Self::RestorePending => std::fmt::Display::fmt(&CoreError::RestoreHomePending, f),
        }
    }
}

impl Admission {
    pub fn run_id(&self) -> Option<&str> {
        match self {
            Self::Admitted { run_id }
            | Self::Duplicate { run_id }
            | Self::Tombstoned { run_id } => Some(run_id),
            Self::ExchangedEventDuplicate
            | Self::Draining
            | Self::NotApproved
            | Self::Disabled
            | Self::RateLimited
            | Self::StateBusy
            | Self::Frozen
            | Self::RestorePending => None,
        }
    }
}

/// The tombstone key of a trigger.
pub fn trigger_key(flow_id: &str, trigger_id: &str) -> String {
    format!("{}:{flow_id}\u{0}{trigger_id}", flow_id.len())
}

/// Scheduling and backlog delivery require both the owner and the Catalog
/// package to be confirmed here. Cleanup and moves have separate rules.
pub(crate) fn execution_ready_sql(flow: &str) -> String {
    format!(
        "({} AND NOT {} AND {})",
        crate::agent_move::not_held(flow),
        home_wait::blocks_execution_sql(flow),
        crate::standing::not_waiting_catalog(flow)
    )
}

pub(crate) fn execution_ready(conn: &rusqlite::Connection, flow: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached(&format!("SELECT {}", execution_ready_sql("?1")))?
        .query_row([flow], |row| row.get(0))?)
}

pub(crate) fn draining(conn: &rusqlite::Connection) -> Result<bool> {
    let v: Option<String> = conn
        .query_row("SELECT value FROM meta WHERE key = 'draining'", [], |r| {
            r.get(0)
        })
        .optional()?;
    Ok(v.as_deref() == Some("1"))
}

/// What the gate found the trigger may be admitted under.
pub(crate) struct Grant {
    pub(crate) version: u32,
    pub(crate) deadline_ms: i64,
    pub(crate) code_hash: [u8; 32],
    pub(crate) state_epoch: u32,
}

/// What admission takes from an approved manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Terms {
    deadline_ms: i64,
    state_epoch: u32,
}

#[cfg(test)]
thread_local! {
    /// How often admission parsed a manifest.
    pub(crate) static MANIFEST_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn approved_terms(text: &str, default_deadline_ms: i64) -> Result<Terms> {
    // The exact manifest and the default deadline it was read with.
    type Cache = std::collections::VecDeque<((String, i64), Terms)>;
    static CACHE: std::sync::OnceLock<std::sync::Mutex<Cache>> = std::sync::OnceLock::new();
    let mut cache = CACHE
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if let Some((_, terms)) = cache
        .iter()
        .find(|((manifest, default), _)| manifest == text && *default == default_deadline_ms)
    {
        return Ok(*terms);
    }
    #[cfg(test)]
    MANIFEST_PARSES.with(|parses| parses.set(parses.get() + 1));
    let manifest = Manifest::parse_stored(text)
        .map_err(|e| CoreError::Corrupt(format!("approved manifest: {e}")))?;
    let terms = Terms {
        deadline_ms: manifest.deadline_ms(default_deadline_ms),
        state_epoch: manifest.state_epoch,
    };
    // Exact bytes validated by this process need not be decoded and checked
    // again on every trigger. Invalid bytes never enter the bounded cache.
    const MAX_VALIDATED_MANIFESTS: usize = 64;
    if cache.len() == MAX_VALIDATED_MANIFESTS {
        cache.pop_front();
    }
    cache.push_back(((text.to_owned(), default_deadline_ms), terms));
    Ok(terms)
}

/// Whether a trigger of `flow` may be admitted now, under `approved`: the flow's
/// approval as read in this transaction, or `None` if it has none. The callers
/// select the slot lookup and how the admission is counted.
pub(crate) fn gate_with_slots(
    conn: &rusqlite::Connection,
    flow: &str,
    approved: Option<&install::Approved>,
    ctx: &AdmitContext,
    holds_slot: impl FnOnce() -> Result<bool>,
    count_admission: impl FnOnce() -> Result<Take>,
) -> Result<std::result::Result<Grant, Admission>> {
    if draining(conn)? {
        return Ok(Err(Admission::Draining));
    }
    if crate::agent_move::flow_held(conn, flow)? {
        return Ok(Err(Admission::Frozen));
    }
    if home_wait::blocks_execution(conn, flow)? {
        return Ok(Err(Admission::RestorePending));
    }
    if crate::packages::removed(conn, flow)? || crate::templates::expired(conn, flow, ctx.now_ms)? {
        return Ok(Err(Admission::NotApproved));
    }
    match install::flow(conn, flow)? {
        None => return Ok(Err(Admission::NotApproved)),
        Some(flow) if !flow.enabled => return Ok(Err(Admission::Disabled)),
        Some(_) => {}
    }
    // The stored code must still be the code that was approved.
    let Some(approved) = approved.filter(|a| a.code_hash == code_hash(&a.script, &a.manifest))
    else {
        return Ok(Err(Admission::NotApproved));
    };
    let terms = approved_terms(&approved.manifest, ctx.default_deadline_ms)?;
    if !crate::state_epoch::matches(conn, flow, terms.state_epoch)? && holds_slot()? {
        return Ok(Err(Admission::StateBusy));
    }
    if let Take::Refused { .. } = count_admission()? {
        return Ok(Err(Admission::RateLimited));
    }
    Ok(Ok(Grant {
        version: approved.version,
        deadline_ms: terms.deadline_ms,
        code_hash: approved.code_hash,
        state_epoch: terms.state_epoch,
    }))
}

pub fn set_draining(tx: &Transaction, on: bool) -> Result<()> {
    tx.execute(
        "INSERT INTO meta (key, value) VALUES ('draining', ?1) \
         ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        [if on { "1" } else { "0" }],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kept_terms_belong_to_the_exact_manifest_and_default_deadline() {
        let manifest = |epoch: u32, deadline: Option<&str>| {
            let mut manifest = serde_json::json!({"id":"terms","version":1,
                "purpose":"Tests what admission keeps.",
                "explanation":"Exercises the terms that admission keeps, without any effect.",
                "trigger":{"schedule":{"interval":"1h"}},"state_epoch":epoch});
            if let Some(deadline) = deadline {
                manifest["deadline"] = serde_json::json!(deadline);
            }
            manifest.to_string()
        };
        let terms = |text: &str, default| {
            let terms = approved_terms(text, default).unwrap();
            (terms.deadline_ms, terms.state_epoch)
        };
        let parses = || MANIFEST_PARSES.with(|parses| parses.get());
        let (first, second, own) = (
            manifest(1, None),
            manifest(2, None),
            manifest(2, Some("2m")),
        );
        let before = parses();
        for _ in 0..4 {
            assert_eq!(terms(&first, 5_000), (5_000, 1));
            assert_eq!(terms(&first, 6_000), (6_000, 1));
            assert_eq!(terms(&second, 5_000), (5_000, 2));
            assert_eq!(terms(&own, 5_000), (120_000, 2));
        }
        // Usually four. Other tests share the cache and can push entries out.
        assert!(parses() - before < 16);
        assert!(approved_terms("{", 5_000).is_err());
    }
}
