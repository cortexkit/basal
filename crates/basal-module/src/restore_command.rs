//! Verifies and applies a service-confirmed restore while the module is stopped.

mod command;
mod error;
pub mod handoff;
mod inventory;
pub mod run;
pub mod stage;
pub mod swap;

pub use command::check_or_place;
pub use error::{RestoreError, RestoreErrorKind};
pub use inventory::here_before_plan;

#[cfg(test)]
mod proof_tests;
#[cfg(test)]
mod test_support;
