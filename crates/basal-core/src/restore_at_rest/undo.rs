//! Evidence carried back to the original store by a stopped restore caller.

mod capture;
pub(crate) mod denial;
mod encoding;
pub(crate) mod ended_attempts;
mod permissions;
pub(crate) mod regrant;
mod requests;
mod timing;
mod transaction;
pub(in crate::restore_at_rest) mod use_mark;

pub use capture::capture;
pub(crate) use permissions::tracking;
pub use permissions::{RemovalDisposition, RemovalRecord, RemovalScope, RemovalSource};
pub use transaction::{ApplyInputs, ApplyOutcome, apply, exchange_applied};
pub use use_mark::ReplacementUse;
pub(crate) use use_mark::mark_used_in_tx;

use encoding::Named;
use requests::Requests;
use serde::{Deserialize, Deserializer, Serialize, de};
use sha2::{Digest, Sha256};

use crate::{CoreError, Result};

const VERSION: u32 = 1;

/// A batch only needs to compare individual rows while it can still change
/// the first-use record. Missing or damaged evidence can never prove non-use.
pub(crate) fn tracking_first_use(conn: &rusqlite::Connection) -> Result<bool> {
    Ok(use_mark::read_unused(conn)?.is_some())
}

/// SHA-256 of [`UndoEffects::canonical_json`]. The caller persists this
/// separately from the value and supplies it on the very first apply.
pub type UndoEffectsDigest = [u8; 32];

/// The value and its independent integrity check, returned together before
/// the caller persists the handoff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedUndoEffects {
    pub effects: UndoEffects,
    pub digest: UndoEffectsDigest,
}

/// Versioned, ordered evidence from exactly one restore. Request identifiers
/// are digests only; neither request contents nor results are carried.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UndoEffects {
    version: u32,
    run_id: String,
    restored_at_ms: i64,
    undone_at_ms: i64,
    replacement_use: ReplacementUse,
    removals: Vec<RemovalRecord>,
    requests: Requests,
}

impl UndoEffects {
    /// Only for a caller that has independently proven the staged store and run
    /// log were never put into service. If the caller captures, that result
    /// governs; do not substitute a never-started value for a capture error.
    pub fn never_started(
        run_id: &str,
        restored_at_ms: i64,
        undone_at_ms: i64,
    ) -> Result<CapturedUndoEffects> {
        let effects = Self::from_parts(
            run_id.into(),
            restored_at_ms,
            undone_at_ms,
            ReplacementUse::Unused,
            Vec::new(),
            Requests::empty(undone_at_ms)?,
        )
        .map_err(|reason| CoreError::Invalid(reason.into()))?;
        Ok(CapturedUndoEffects {
            digest: effects.digest(),
            effects,
        })
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn restored_at_ms(&self) -> i64 {
        self.restored_at_ms
    }

    pub fn undone_at_ms(&self) -> i64 {
        self.undone_at_ms
    }

    pub fn replacement_use(&self) -> ReplacementUse {
        self.replacement_use
    }

    pub fn removals(&self) -> &[RemovalRecord] {
        &self.removals
    }

    /// An absent or empty original needs a store only if it must carry effects.
    pub fn needs_store(&self) -> bool {
        self.replacement_use != ReplacementUse::Unused
            || !self.removals.is_empty()
            || !self.requests.is_empty()
    }

    /// Version 1 uses compact JSON in declared field order. Removals are in
    /// source-key order, and the encoding has no maps with arbitrary keys.
    pub fn canonical_json(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("Undo effects contain only JSON primitives and records")
    }

    pub fn digest(&self) -> UndoEffectsDigest {
        Sha256::digest(self.canonical_json()).into()
    }

    fn from_parts(
        run_id: String,
        restored_at_ms: i64,
        undone_at_ms: i64,
        replacement_use: ReplacementUse,
        removals: Vec<RemovalRecord>,
        requests: Requests,
    ) -> std::result::Result<Self, &'static str> {
        let effects = Self {
            version: VERSION,
            run_id,
            restored_at_ms,
            undone_at_ms,
            replacement_use,
            removals,
            requests,
        };
        effects.validate()?;
        Ok(effects)
    }

    fn validate(&self) -> std::result::Result<(), &'static str> {
        if self.run_id.is_empty() {
            return Err("Undo run id is empty");
        }
        timing::validate_times(self.restored_at_ms, self.undone_at_ms)?;
        self.requests.validate(self.undone_at_ms)?;
        for record in &self.removals {
            record.validate()?;
        }
        if self
            .removals
            .windows(2)
            .any(|pair| pair[0].source >= pair[1].source)
        {
            return Err("duplicate or out-of-order Undo removal identities");
        }
        Ok(())
    }
}

impl<'de> Deserialize<'de> for UndoEffects {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fields {
            version: u32,
            run_id: String,
            restored_at_ms: i64,
            undone_at_ms: i64,
            replacement_use: ReplacementUse,
            removals: Vec<Named<RemovalRecord>>,
            requests: Named<Requests>,
        }

        let Named(fields) = Named::<Fields>::deserialize(deserializer)?;
        if fields.version != VERSION {
            return Err(de::Error::custom("unsupported Undo effects version"));
        }
        Self::from_parts(
            fields.run_id,
            fields.restored_at_ms,
            fields.undone_at_ms,
            fields.replacement_use,
            fields
                .removals
                .into_iter()
                .map(|Named(record)| record)
                .collect(),
            fields.requests.0,
        )
        .map_err(de::Error::custom)
    }
}

#[cfg(test)]
mod capture_tests;
#[cfg(test)]
mod removal_tracking_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) mod use_mark_tests;
