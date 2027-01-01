//! basal's runtime core: everything with durable state.
//!
//! - [`store`]: the SQLite store, its durability settings and schema.
//! - [`admission`]: one run per trigger, deduplicated, tombstoned after
//!   pruning.
//! - [`run_log`], [`run_records`] and [`run_store`]: the append-only run log,
//!   each live run's records in it, and the in-memory actor that owns them.
//! - [`run_store_sql`]: the SQLite control plane: live-run rows, finished-run
//!   history, obligations and receipts.
//! - [`runs`]: activation ownership tokens and run snapshots.
//! - [`run_driver`] and [`runtime`]: an activation driven on a worker
//!   channel, calls dispatched concurrently to a [`basal_host::Host`],
//!   completions accepted from anywhere.
//! - [`gate`]: before every activation, core is asked whether it still
//!   stands behind the run's flow version.
//! - [`reconcile`], [`retention`] and [`ops`]: the operator's side.
//! - [`manifest`] and [`install`]: what a flow may do, validated against
//!   the catalog, approved by code hash, disabled at once.
//! - [`authorize`], [`tokens`], [`kv`] and [`rate`]: what
//!   decides, in the parent and before dispatch, whether a call may go out
//!   and how much a flow may spend.
//! - [`clock`]: the time those limits read, settable in tests.
//! - [`cards`]: the consent card between installing a version and
//!   approving it.
//! - [`decisions`]: the operator decision cards basal raises itself, for
//!   reconciling an unknown call and re-enabling an auto-disabled flow.
//! - [`dry_run_text`]: a dry run's result in plain words, for the install
//!   card.
//! - [`schedule`]: schedule triggers, due times in a named zone, missed
//!   fires, and their admission.
//! - [`codemode`]: codemode runs and calls, stored apart from flow runs,
//!   with the catalog digest and input schema checks.
//!
//! The core never spawns a process and never links the worker. It drives a
//! worker through [`channel::WorkerChannel`], so whoever owns the pool
//! supplies real processes.

pub mod admission;
pub mod agent_move;
pub mod agent_retirement;
pub mod attribution;

pub mod authorize;
pub mod card_render;
pub mod cards;
pub mod change_bell;
pub mod channel;
pub mod classify_cost;
pub mod clock;
mod closed_obligations;
pub mod codemode;
pub mod decisions;
pub mod display;
mod dry_run_runtime;
mod preparation;
pub use dry_run_runtime::{
    PreparedPreview, PreviewBinding, PreviewPrepareError, ScratchRuntime, remove_abandoned_scratch,
};
pub mod bus_outbox;
pub mod catalog_consumer;
mod catalog_copy_cards;
mod catalog_templates;
pub mod catalog_use;
mod driver;
pub mod dry_run_text;
pub mod error;
pub mod events;
pub mod exchanged_requests;
pub mod flow_actions;
mod flow_card_renewal;
#[cfg(test)]
mod flow_card_renewal_tests;
mod flow_ops;
pub mod flow_scope;
#[cfg(test)]
#[path = "flow_secrets_runtime_tests.rs"]
mod flow_secrets_runtime_tests;
pub mod gate;
mod grant_growth;
pub mod grant_loss;
pub mod hooks;
pub mod ids;
pub mod install;
pub mod install_policy;
pub mod install_status;
pub mod kv;
pub mod mail_notices;
pub mod maintenance;
pub mod manifest;
pub mod model;
pub mod ops;
pub mod overview_changes;
pub mod owner_cards;
pub mod owner_notice;
pub mod packages;
pub mod persona;
mod persona_off;
pub mod project_folders;
pub mod rate;
pub mod reconcile;
mod refusal_receipt;
mod replacement;
pub mod replacement_decision;
mod replacement_stop;
pub mod residence_epoch;
pub mod restore_at_rest;
pub mod restore_inventory;
pub mod retention;
#[cfg(any(test, feature = "test-support"))]
mod rig_projection;
pub mod run_admission;
pub mod run_cutover;
pub mod run_decisions;
pub mod run_driver;
pub mod run_host;
pub mod run_log;
mod run_readers;
pub mod run_records;
mod run_removal;
mod run_retention;
pub mod run_store;
pub mod run_store_sql;
pub mod runs;
pub mod runtime;
pub mod schedule;
#[path = "run_cutover/schema.rs"]
pub mod schema;
mod secret_install_wait;
mod secret_revocation;
mod serving_install;
mod staged_runtime;
#[cfg(any(test, feature = "test-support"))]
pub use staged_runtime::fixtures::CallInspection;
pub mod sqlite;
mod standing;
pub mod state_epoch;
pub mod store;
mod stored_secret;
pub mod template_events;
pub mod template_menu;
pub mod templates;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
mod undecided;

pub use admission::{Admission, TriggerSpec};
pub use authorize::ShellDenylist;
pub use channel::{ChannelError, WorkerChannel, WorkerSource};
pub use clock::Clock;
pub use error::{CoreError, Result};
pub use gate::{InstallGate, RevokeCause};
pub use hooks::{Boundary, Hooks, NoHooks, Step};
pub use install::{
    Actor, InstallError, InstallRequest, Installed, ProtectingOs, Protection, Warning,
};
pub use kv::KvLimits;
pub use manifest::{Manifest, ManifestError};
pub use model::{CallRow, DispatchState, Run, RunState, StoredClass};
pub use rate::RateLimits;
pub use reconcile::Resolution;
pub use replacement::consume_replacement_veto;
pub use retention::PruneReport;
pub use run_readers::{RunSummary, UnfinishedRun};
pub use runtime::RunLimits;
pub use runtime::{ActivationEnd, Config, Runtime};
pub use schedule::{ScheduleSpec, Scheduler, SchedulerConfig};
pub use standing::preview::{PackagePreview, PreviewCopy, PreviewSelection};
pub use store::{Durability, Pragmas, RestoreHold, Store, Synchronous};

#[cfg(test)]
mod runtime_authorization_regressions;
