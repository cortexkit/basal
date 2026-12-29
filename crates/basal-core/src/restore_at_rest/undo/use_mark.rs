use serde::{Deserialize, Serialize};

/// Only intact, matching evidence can prove the replacement never did work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplacementUse {
    Unused,
    Used,
}
