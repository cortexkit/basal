//! Codemode: one short JavaScript program, run once in a fresh confined
//! worker, that calls tools from a catalog and returns one result.
//!
//! This module holds what codemode keeps durable and the pure checks
//! admission needs:
//!
//! - [`store`]: the run and call tables, kept apart from the flow journal,
//!   with conditional outcome and terminal writes;
//! - [`retention`]: the sweep that prunes a run 24 hours after it ends and
//!   leaves a permanent tombstone;
//! - [`canonical`]: RFC 8785 canonical JSON;
//! - [`catalog`]: the catalog digest and tool input schema compilation.
//! - [`admission`]: ordered checks and a transaction that grants at most one
//!   caller permission to start a run.
//! - [`supervisor`]: blocking worker supervision, one-attempt tool dispatch and
//!   ordered termination, independent of the flow driver.
//! - `step_hooks`: the plugins of a session that check tool calls, asked for
//!   the calls of its programs.
//!
//! Codemode rows never enter the flow machinery: no journal row, lease,
//! retry, suspension, replay, reconcile, flow retention or flow op reads or
//! writes these tables.

mod abilities;
pub mod admission;
pub mod canonical;
pub mod catalog;
mod names;
pub mod retention;
pub mod scope;
mod start_times;
mod step_hooks;
pub mod store;
pub mod supervisor;

/// The code of the stored warning for a completed run whose return value was
/// too large to keep. Its `bytes` is the value's size and its `message` the
/// sentence the reader sees.
pub const RESULT_NOT_KEPT: &str = "result_not_kept";

/// Set to true beside a run's stored limits, and in its result, when the
/// definition its caller holds has `run_id`, so a reply may offer reading on.
/// Absent for a call pinned to an earlier definition and for runs stored
/// before the tool had `run_id`.
pub const READ_ON: &str = "read_on";

/// `93411` as `93,411`.
pub fn grouped(n: u64) -> String {
    let digits = n.to_string();
    let mut text = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index != 0 && (digits.len() - index).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}
