//! Verifies and applies a service-confirmed restore while the module is stopped.

mod error;
pub mod handoff;
mod inventory;
pub mod run;
pub mod stage;
pub mod swap;

pub use error::{RestoreError, RestoreErrorKind};
pub use inventory::here_before_plan;

#[cfg(test)]
mod proof_tests;
#[cfg(test)]
mod test_support;
