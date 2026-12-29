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

fn require_no_undo_handoff(lock: &crate::restore_lock::RestoreLock) -> Result<(), RestoreError> {
    match lock.handoff_present() {
        Ok(false) => Ok(()),
        Ok(true) | Err(_) => Err(RestoreError::new(RestoreErrorKind::UndoPending)),
    }
}

#[cfg(test)]
mod proof_tests;
#[cfg(test)]
mod test_support;
#[cfg(test)]
pub(crate) mod undo_handoff;
