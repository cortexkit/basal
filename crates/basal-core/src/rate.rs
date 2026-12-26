//! The per-flow run rate limit, the dispatch budget, and auto-disable.
//!
//! Each flow may admit a bounded number of runs and dispatch a bounded
//! number of calls per rate window. The counters are durable, so a restart
//! does not reset them. A window in which either limit refused something is
//! saturated; a flow saturated for K consecutive windows is disabled and
//! its owner is told, which bounds what a loop the cause-propagation rule
//! cannot see (a round trip through an outside system) can cost.
//!
//! Windows are fixed intervals anchored at the Unix epoch, like token
//! windows, so "consecutive" means adjacent window numbers: a window with
//! no refusal, or no activity at all, breaks the streak.
//!
//! Events that wait in a flow's queue are not such a refusal. Working off a
//! burst fills several windows in a row without anything being wrong, so an
//! event marks a window only when it finds the queue full as well.

use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::error::{CoreError, Result};
use crate::install::{self, Actor};

/// The start of the window containing `now_ms`.
pub(crate) fn window_start(now_ms: i64, window_ms: i64) -> i64 {
    if window_ms <= 0 {
        return now_ms;
    }
    now_ms.div_euclid(window_ms) * window_ms
}

/// The limits, from the runtime's configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimits {
    pub window: Duration,
    /// Runs admitted per flow per window.
    pub max_runs: u32,
    /// Calls dispatched to hosts per flow per window.
    pub max_dispatches: u32,
    /// Consecutive saturated windows after which the flow is disabled.
    pub saturated_windows_to_disable: u32,
}

impl Default for RateLimits {
    fn default() -> Self {
        Self {
            window: Duration::from_secs(60),
            max_runs: 60,
            max_dispatches: 600,
            saturated_windows_to_disable: 3,
        }
    }
}

impl RateLimits {
    fn window_ms(&self) -> Result<i64> {
        let ms = i64::try_from(self.window.as_millis())
            .map_err(|_| CoreError::Invalid("rate window too long".into()))?;
        if ms <= 0 {
            return Err(CoreError::Invalid("rate window must be positive".into()));
        }
        Ok(ms)
    }
}

/// Which limit a step counts against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Run,
    Dispatch,
}

/// What [`take`] decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Take {
    Allowed,
    /// The window's limit is reached. `disabled` says whether this refusal
    /// completed K saturated windows in a row and disabled the flow.
    Refused {
        disabled: bool,
    },
}

/// Counts one more admission or dispatch of the flow in the window that
/// contains `now_ms`, or refuses it when the window is full: [`check`]
/// then, if allowed, [`count`].
pub fn take(
    tx: &Transaction,
    flow_id: &str,
    kind: Kind,
    now_ms: i64,
    limits: &RateLimits,
) -> Result<Take> {
    let take = check(tx, flow_id, kind, now_ms, limits)?;
    if take == Take::Allowed {
        increment(tx, flow_id, kind, now_ms, limits)?;
    }
    Ok(take)
}

/// Admission on the control-plane tables stays pure SQLite, including its notice.
pub(crate) fn take_staged(
    tx: &Transaction,
    flow_id: &str,
    kind: Kind,
    now_ms: i64,
    limits: &RateLimits,
) -> Result<Take> {
    let take = check_with_notice(
        tx,
        flow_id,
        kind,
        now_ms,
        limits,
        crate::owner_notice::auto_disabled,
    )?;
    if take == Take::Allowed {
        increment(tx, flow_id, kind, now_ms, limits)?;
    }
    Ok(take)
}

/// Counts one admission of an event if its window has room. An event that finds
/// the window full waits in its flow's queue instead of being lost, so this
/// refusal does not mark the window as saturated, unlike [`take_staged`].
pub(crate) fn take_queued(
    tx: &Transaction,
    flow_id: &str,
    now_ms: i64,
    limits: &RateLimits,
) -> Result<Take> {
    if !has_room(tx, flow_id, Kind::Run, now_ms, limits)? {
        return Ok(Take::Refused { disabled: false });
    }
    increment(tx, flow_id, Kind::Run, now_ms, limits)?;
    Ok(Take::Allowed)
}

fn column(kind: Kind, limits: &RateLimits) -> (&'static str, u32) {
    match kind {
        Kind::Run => ("runs", limits.max_runs),
        Kind::Dispatch => ("dispatches", limits.max_dispatches),
    }
}

/// Counts one admission or dispatch in the current window. Call it only
/// after [`check`] allowed it, in the same transaction, once nothing else
/// can refuse the step: the count commits with the run or call it counts.
pub fn count(
    tx: &Transaction,
    flow_id: &str,
    kind: Kind,
    now_ms: i64,
    limits: &RateLimits,
) -> Result<()> {
    let window_ms = limits.window_ms()?;
    let start = window_start(now_ms, window_ms);
    tx.execute(
        "INSERT OR IGNORE INTO rate_windows (flow_id, window_ms, window_start) VALUES (?1, ?2, ?3)",
        params![flow_id, window_ms, start],
    )?;
    increment(tx, flow_id, kind, now_ms, limits)
}

// Called after either count or check has created the current window.
fn increment(
    tx: &Transaction,
    flow_id: &str,
    kind: Kind,
    now_ms: i64,
    limits: &RateLimits,
) -> Result<()> {
    let window_ms = limits.window_ms()?;
    let start = window_start(now_ms, window_ms);
    let (column, _) = column(kind, limits);
    tx.execute(
        &format!(
            "UPDATE rate_windows SET {column} = {column} + 1 WHERE flow_id = ?1 \
             AND window_ms = ?2 AND window_start = ?3"
        ),
        params![flow_id, window_ms, start],
    )?;
    Ok(())
}

/// An intent was counted but the daemon subsequently proved a readiness
/// refusal was never forwarded. Refund only that dispatch's original window.
pub fn refund_dispatch(
    tx: &Transaction,
    flow_id: &str,
    at: i64,
    limits: &RateLimits,
) -> Result<()> {
    let window_ms = limits.window_ms()?;
    tx.execute("UPDATE rate_windows SET dispatches=MAX(dispatches-1,0) WHERE flow_id=?1 AND window_ms=?2 AND window_start=?3",params![flow_id,window_ms,window_start(at,window_ms)])?;
    Ok(())
}

/// Whether the window that contains `now_ms` has room for one more
/// admission or dispatch. A refusal marks the window saturated and, when
/// that completes K saturated windows in a row, disables the flow; both
/// commit with the caller's transaction, together with the rejection the
/// refusal causes.
pub fn check(
    tx: &Transaction,
    flow_id: &str,
    kind: Kind,
    now_ms: i64,
    limits: &RateLimits,
) -> Result<Take> {
    check_with_notice(
        tx,
        flow_id,
        kind,
        now_ms,
        limits,
        crate::owner_notice::auto_disabled_committed,
    )
}

fn check_with_notice(
    tx: &Transaction,
    flow_id: &str,
    kind: Kind,
    now_ms: i64,
    limits: &RateLimits,
    notice: fn(&Transaction, &str, i64) -> Result<()>,
) -> Result<Take> {
    if has_room(tx, flow_id, kind, now_ms, limits)? {
        return Ok(Take::Allowed);
    }
    saturate(tx, flow_id, kind, now_ms, limits, notice)
}

/// Whether the window that contains `now_ms` can take one more run. It only
/// reads: a window without a row hasn't had a run yet.
pub(crate) fn run_fits(
    conn: &Connection,
    flow_id: &str,
    now_ms: i64,
    limits: &RateLimits,
) -> Result<bool> {
    let window_ms = limits.window_ms()?;
    let used: Option<i64> = conn
        .query_row(
            "SELECT runs FROM rate_windows WHERE flow_id = ?1 AND window_ms = ?2 \
             AND window_start = ?3",
            params![flow_id, window_ms, window_start(now_ms, window_ms)],
            |r| r.get(0),
        )
        .optional()?;
    Ok(used.unwrap_or(0) < i64::from(limits.max_runs))
}

/// Whether the window that contains `now_ms` can take one more. Creates the
/// window's row, which the caller may then count in.
fn has_room(
    tx: &Transaction,
    flow_id: &str,
    kind: Kind,
    now_ms: i64,
    limits: &RateLimits,
) -> Result<bool> {
    let window_ms = limits.window_ms()?;
    let start = window_start(now_ms, window_ms);
    tx.execute(
        "INSERT OR IGNORE INTO rate_windows (flow_id, window_ms, window_start) VALUES (?1, ?2, ?3)",
        params![flow_id, window_ms, start],
    )?;
    let (column, max) = column(kind, limits);
    let used: i64 = tx.query_row(
        &format!(
            "SELECT {column} FROM rate_windows WHERE flow_id = ?1 AND window_ms = ?2 \
             AND window_start = ?3"
        ),
        params![flow_id, window_ms, start],
        |r| r.get(0),
    )?;
    Ok(used < i64::from(max))
}

/// Commit the new-path saturation decision after its identity prefix is synced.
/// The caller checked committed plus live accounting under the accounting lock.
pub(crate) fn saturate_dispatch(
    tx: &Transaction,
    flow_id: &str,
    now_ms: i64,
    limits: &RateLimits,
) -> Result<Take> {
    saturate(
        tx,
        flow_id,
        Kind::Dispatch,
        now_ms,
        limits,
        crate::owner_notice::auto_disabled,
    )
}

fn saturate(
    tx: &Transaction,
    flow_id: &str,
    kind: Kind,
    now_ms: i64,
    limits: &RateLimits,
    notice: fn(&Transaction, &str, i64) -> Result<()>,
) -> Result<Take> {
    let window_ms = limits.window_ms()?;
    let start = window_start(now_ms, window_ms);
    let (_, max) = column(kind, limits);
    tx.execute(
        "INSERT OR IGNORE INTO rate_windows(flow_id,window_ms,window_start) VALUES (?1,?2,?3)",
        params![flow_id, window_ms, start],
    )?;
    tx.execute(
        "UPDATE rate_windows SET saturated = 1 WHERE flow_id = ?1 AND window_ms = ?2 \
         AND window_start = ?3",
        params![flow_id, window_ms, start],
    )?;
    let k = i64::from(limits.saturated_windows_to_disable.max(1));
    let earliest = start - (k - 1) * window_ms;
    let streak: i64 = tx.query_row(
        "SELECT COUNT(*) FROM rate_windows WHERE flow_id = ?1 AND window_ms = ?2 \
         AND saturated = 1 AND window_start BETWEEN ?3 AND ?4",
        params![flow_id, window_ms, earliest, start],
        |r| r.get(0),
    )?;
    if streak < k {
        return Ok(Take::Refused { disabled: false });
    }
    let reason = format!(
        "{k} consecutive saturated rate windows of {} ms (limits: {} runs, {} dispatches per window)",
        window_ms, limits.max_runs, limits.max_dispatches
    );
    let disabled =
        install::disable(tx, flow_id, &Actor::Runtime, &reason, now_ms).map_err(|e| match e {
            install::InstallError::Store(e) => e,
            other => CoreError::Invalid(other.to_string()),
        })?;
    if disabled {
        notice(tx, flow_id, now_ms)?;
        // The operator decides whether the flow runs again, on a re-enable
        // card. The card's row, holding the limit that tripped, the window
        // and the saturated-window count as they are now, is written in
        // this transaction, so the disable and the intent to ask about it
        // commit together or not at all.
        let rule = basal_host::DecisionContext::Reenable {
            disabled_at_ms: now_ms,
            disabled_reason: match kind {
                Kind::Run => basal_host::DisabledReason::RunLimitSaturated,
                Kind::Dispatch => basal_host::DisabledReason::DispatchLimitSaturated,
            },
            limit: max,
            window_ms: window_ms.unsigned_abs(),
            saturated_windows: limits.saturated_windows_to_disable.max(1),
        };
        crate::decisions::record_auto_disable(tx, flow_id, &rule, now_ms)?;
    }
    Ok(Take::Refused { disabled })
}
