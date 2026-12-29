use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};

pub(crate) mod tracking;

/// A vault removal names all versions explicitly or one positive version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RemovalScope {
    AllVersions {},
    OneVersion { version: NonZeroU32 },
}

impl RemovalScope {
    pub(super) fn sql_fields(self) -> (&'static str, Option<NonZeroU32>) {
        match self {
            Self::AllVersions {} => ("all_versions", None),
            Self::OneVersion { version } => ("one_version", Some(version)),
        }
    }
}

/// Identity in the outgoing store, not authority to address any job in the
/// returning store. Variant and field order define the canonical record order.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RemovalSource {
    LocalJob {
        seq: i64,
    },
    Transferred {
        exchange_id: String,
        position: u64,
    },
    DenialOnly {
        install_id: String,
        scope: RemovalScope,
    },
}

/// Whether delivery is still owed. Denial-only removals never authorize a send,
/// including when a later Undo carries one as a transferred record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemovalDisposition {
    Confirmed,
    Waiting,
    Unknown,
    DefiniteFailure,
    DenialOnly,
}

/// Compact removal evidence, not a received card or a saved request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemovalRecord {
    pub source: RemovalSource,
    pub flow_id: String,
    pub install_id: String,
    pub scope: RemovalScope,
    pub version: NonZeroU32,
    pub catalog: bool,
    pub retirement: bool,
    pub disposition: RemovalDisposition,
}

impl RemovalRecord {
    pub(super) fn validate(&self) -> Result<(), &'static str> {
        if self.flow_id.is_empty() || self.install_id.is_empty() {
            return Err("a removal must identify its flow and installation");
        }
        if let RemovalScope::OneVersion { version } = self.scope
            && version != self.version
        {
            return Err("the removal selector does not match the associated version");
        }
        match &self.source {
            RemovalSource::LocalJob { seq } => {
                if *seq <= 0 || self.disposition == RemovalDisposition::DenialOnly {
                    return Err("invalid local removal job identity or disposition");
                }
            }
            RemovalSource::Transferred {
                exchange_id,
                position,
            } => {
                if exchange_id.is_empty() || i64::try_from(*position).is_err() {
                    return Err("invalid transferred removal identity");
                }
            }
            RemovalSource::DenialOnly { install_id, scope } => {
                if *install_id != self.install_id
                    || *scope != self.scope
                    || self.disposition != RemovalDisposition::DenialOnly
                {
                    return Err("the removal does not match its denial-only identity");
                }
            }
        }
        Ok(())
    }
}
