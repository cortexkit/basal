//! Verifies inputs for a stopped restore without changing the original data.

mod error;
pub mod handoff;
mod inventory;
pub mod run;
pub mod stage;

pub use error::{RestoreError, RestoreErrorKind};

#[cfg(test)]
mod proof_tests;
#[cfg(test)]
mod test_support;
