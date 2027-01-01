//! `ck-basal`, the supervised module: basal's core turned into a running
//! service.
//!
//! - [`manifest`]: the subc manifest, built in Rust.
//! - [`serve`]: the subc handler; [`caller`]: who is calling, from the
//!   daemon's stamp on the route.
//! - [`module`]: the module assembled, recovery first.
//! - [`pool`] and [`process`]: confined worker processes, bound to one flow
//!   each, kept warm.
//! - [`engine`]: the loops that tick schedules, enforce deadlines and drive
//!   runs.
//! - [`ops`]: the `flow.*` ops and their authorization; [`card`]: the
//!   install card; [`dryrun`]: the capture-only (or operator-live) dry run.
//! - [`fatal`]: a store failure ends the process so recovery can run.
//! - [`metrics`]: the module's own counters.
//! - [`unconfigured`]: hosts that refuse everything, for tests; [`harness`]: the same module against the mocks, driven
//!   over stdio for tests.
//! - `windows` (Windows only): the worker started through `basal-launch`,
//!   its kill, and the exit codes that are confinement faults.
//! - `rig_kill` (unit tests or the `rig-kill-hook` feature): the one-shot kill
//!   switch the ckdev-flows rig's contract suite uses for its crash case.

pub mod agent_data;
pub mod caller;
pub mod card;
mod catalog_card_worker;
mod catalog_consumer;
#[cfg(test)]
#[path = "../tests/flow_causes/samples.rs"]
#[allow(dead_code)] // Some fixture helpers are used only by integration tests.
mod cause_samples;
pub mod codemode;
mod diagnostics_findings;
mod display;
pub mod dryrun;
pub mod engine;
pub mod events;
pub mod fatal;
mod flow_causes;
#[cfg(any(test, feature = "test-support"))]
pub mod harness;
mod health_summary;
mod key_lock;
pub mod mail_inbox;
pub mod mail_port;
mod mail_worker;
pub mod manifest;
pub mod metrics;
pub mod module;
pub mod ops;
mod overview_watch;
#[cfg(test)]
#[path = "../tests/common/phone_vector_rows.rs"]
mod phone_vector_rows;
pub mod pool;
pub mod process;
// Exercise evidence capture in ordinary unit tests without enabling a kill
// switch in deployed binaries, which still require the explicit feature.
mod flow_tool;
pub mod restore_command;
pub mod restore_lock;
mod restore_service;
#[cfg(any(test, feature = "rig-kill-hook"))]
pub mod rig_kill;
mod schema_history;
pub mod scope_connection;
pub mod serve;
pub mod tool;
pub mod unconfigured;
#[cfg(windows)]
mod windows;
