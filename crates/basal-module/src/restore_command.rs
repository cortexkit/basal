//! Verifies inputs for a stopped restore without changing the original data.

mod error;
pub mod run;

pub use error::{RestoreError, RestoreErrorKind};

#[cfg(test)]
mod test_support;
