//! Observes review boundaries in the caller's SQLite snapshot without writing.

use std::fmt;

use rusqlite::Transaction;

use super::{EndFact, Watermark};
use crate::{
    Result, Store,
    restore_at_rest::binding::{self, Binding, Evidence},
};

#[derive(Debug, PartialEq, Eq)]
pub(in crate::restore_at_rest) struct Crossing {
    pub(in crate::restore_at_rest) boundary_ms: i64,
    pub(in crate::restore_at_rest) run_id: String,
    pub(in crate::restore_at_rest) summary_digest: String,
    pub(in crate::restore_at_rest) end_facts: Vec<EndFact>,
}

pub(in crate::restore_at_rest) enum Snapshot {
    NotHeld,
    AdvancementNeeded(Crossing),
    Ready {
        binding: Box<Binding>,
        effective_cutoff: i64,
        next_due_ms: Option<i64>,
    },
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotHeld => f.write_str("NotHeld"),
            Self::AdvancementNeeded(crossing) => {
                f.debug_tuple("AdvancementNeeded").field(crossing).finish()
            }
            Self::Ready {
                effective_cutoff,
                next_due_ms,
                ..
            } => f
                .debug_struct("Ready")
                .field("effective_cutoff", effective_cutoff)
                .field("next_due_ms", next_due_ms)
                .finish_non_exhaustive(),
        }
    }
}

/// `tx` is the caller's snapshot on `store`. A newly observed crossing cannot
/// be used for review until it is committed under the writer lock.
pub(in crate::restore_at_rest) fn read(store: &Store, tx: &Transaction<'_>) -> Result<Snapshot> {
    let Evidence::Held(binding) = binding::load_binding(tx)? else {
        return Ok(Snapshot::NotHeld);
    };
    let watermark = &binding.watermark;
    let summary = &binding.summary;
    let now = store.configured_now_ms();
    if let Some(boundary_ms) = watermark.latest_crossing(summary, now) {
        let Watermark {
            run_id,
            summary_digest,
            end_facts,
            ..
        } = binding.watermark;
        return Ok(Snapshot::AdvancementNeeded(Crossing {
            boundary_ms,
            run_id,
            summary_digest,
            end_facts,
        }));
    }
    let effective_cutoff = watermark.review_cutoff(summary, now);
    Ok(Snapshot::Ready {
        effective_cutoff,
        next_due_ms: watermark.next_review_boundary(summary, effective_cutoff),
        binding,
    })
}
