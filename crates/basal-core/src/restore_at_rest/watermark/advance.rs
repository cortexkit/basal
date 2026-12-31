//! Advances the restore review cutoff under the SQLite writer lock.

use std::fmt;

use rusqlite::Transaction;

use super::read::Crossing;
#[cfg(test)]
use super::read::{self, Snapshot};
#[cfg(test)]
use crate::Store;
use crate::{
    CoreError, Result, clock,
    restore_at_rest::binding::{self, Binding, Evidence},
};

pub(in crate::restore_at_rest) enum Outcome {
    NotHeld,
    Ready {
        binding: Box<Binding>,
        effective_cutoff: i64,
        next_due_ms: Option<i64>,
        recorded: bool,
    },
}

impl fmt::Debug for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotHeld => f.write_str("NotHeld"),
            Self::Ready {
                effective_cutoff,
                next_due_ms,
                recorded,
                ..
            } => f
                .debug_struct("Ready")
                .field("effective_cutoff", effective_cutoff)
                .field("next_due_ms", next_due_ms)
                .field("recorded", recorded)
                .finish_non_exhaustive(),
        }
    }
}

/// Uses the writer-entry time of a transaction from `Store::write` or
/// `Store::write_after_commit`. Any result derived from this snapshot must
/// stay inside the caller until commit succeeds.
pub(in crate::restore_at_rest) fn advance(
    tx: &Transaction<'_>,
    observed: Option<&Crossing>,
) -> Result<Outcome> {
    let write_at = clock::write_time().ok_or_else(|| {
        CoreError::Store("restore review advancement requires a store write transaction".into())
    })?;
    let Evidence::Held(mut binding) = binding::load_binding(tx)? else {
        return Ok(Outcome::NotHeld);
    };
    let summary = &binding.summary;
    let watermark = &mut binding.watermark;
    let cutoff = watermark.review_cutoff(summary, write_at);
    // Keep an observed crossing even if the clock rolled back while waiting
    // for the writer, but never carry it across a different binding.
    let observed_boundary = observed
        .filter(|crossing| {
            crossing.run_id == watermark.run_id
                && crossing.summary_digest == watermark.summary_digest
                && crossing.end_facts == watermark.end_facts
                && crossing.boundary_ms > cutoff
        })
        .map(|crossing| crossing.boundary_ms);
    let crossing = observed_boundary.max(watermark.latest_crossing(summary, write_at));
    if let Some(boundary_ms) = crossing {
        // A newly crossed deadline invalidates the displayed review before its
        // eligibility is checked again. Validate the veto before saving that deadline.
        crate::replacement::veto_for_run(tx, &summary.run_id)?;
        watermark.cutoff = Some(boundary_ms);
        watermark.check_boundaries(summary)?;
        watermark.checksum = watermark.checksum()?;
        watermark.save(tx)?;
    }
    let effective_cutoff = watermark.review_cutoff(summary, write_at);
    Ok(Outcome::Ready {
        effective_cutoff,
        next_due_ms: watermark.next_review_boundary(summary, effective_cutoff),
        binding,
        recorded: crossing.is_some(),
    })
}

/// Reads the committed cutoff and opens a writer only for an observed crossing.
#[cfg(test)]
pub(in crate::restore_at_rest) fn read_store(store: &Store) -> Result<Outcome> {
    let snapshot = store.read(|conn| {
        let tx = conn.unchecked_transaction()?;
        let snapshot = read::read(store, &tx)?;
        tx.commit()?;
        Ok(snapshot)
    })?;
    match snapshot {
        Snapshot::NotHeld => Ok(Outcome::NotHeld),
        Snapshot::Ready {
            binding,
            effective_cutoff,
            next_due_ms,
        } => Ok(Outcome::Ready {
            binding,
            effective_cutoff,
            next_due_ms,
            recorded: false,
        }),
        Snapshot::AdvancementNeeded(crossing) => store.write(|tx| advance(tx, Some(&crossing))),
    }
}
