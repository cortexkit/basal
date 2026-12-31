//! Composes the committed cutoff and local evidence in one SQLite snapshot.

use std::fmt;

use rusqlite::Transaction;

use crate::catalog_consumer::held::release::{ReleaseEvidence, set::CatalogEvidenceEpoch};
use crate::replacement::veto_for_run;
use crate::{Result, Store};

use super::super::{
    binding::Binding,
    watermark::{advance, read},
};
use super::{
    candidates::{self, Candidates, Kind, Owner},
    findings::{self, Finding, Join},
};

mod reuse;

pub(in crate::restore_at_rest) use reuse::recompute_with_evidence;
pub use reuse::{Recompute, recompute};

/// Capture this for the same store before establishing the read snapshot.
#[derive(Clone, Copy)]
pub struct CatalogEpoch<'a> {
    store: &'a Store,
    epoch: CatalogEvidenceEpoch,
}

impl<'a> CatalogEpoch<'a> {
    pub fn capture(store: &'a Store) -> Self {
        Self {
            store,
            epoch: store.capture_held_catalog_epoch(),
        }
    }

    pub(in crate::restore_at_rest) fn unchanged(self) -> bool {
        self.epoch == self.store.capture_held_catalog_epoch()
    }

    pub(in crate::restore_at_rest) fn allows_confirmation(self) -> bool {
        self.epoch.allows_confirmation(self.store)
    }
}

/// A reminder became due or a held instance reached its end, but the read
/// snapshot did not yet record the crossing.
pub struct Advancement(read::Crossing);

impl Advancement {
    /// End the read transaction and leave the [`Store::read`] closure before
    /// calling this on the same store. The writer uses the observed crossing
    /// even if the clock has moved back, and returns a fresh snapshot only
    /// after commit.
    pub fn advance_store(self, store: &Store) -> Result<Option<Snapshot>> {
        store.write(|tx| {
            let epoch = CatalogEpoch::capture(store);
            match advance::advance(tx, Some(&self.0))? {
                advance::Outcome::NotHeld => Ok(None),
                advance::Outcome::Ready {
                    binding,
                    effective_cutoff,
                    next_due_ms,
                    ..
                } => compose(tx, epoch, binding, effective_cutoff, next_due_ms, None).map(Some),
            }
        })
    }
}

impl fmt::Debug for Advancement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Advancement").finish_non_exhaustive()
    }
}

pub enum SnapshotRead {
    NotHeld,
    AdvancementNeeded(Advancement),
    Ready(Snapshot),
}

impl fmt::Debug for SnapshotRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotHeld => f.write_str("NotHeld"),
            Self::AdvancementNeeded(_) => f.write_str("AdvancementNeeded"),
            Self::Ready(_) => f.debug_struct("Ready").finish_non_exhaustive(),
        }
    }
}

/// Local evidence for gathering independent findings. It carries no payload,
/// settings, or reminder text, and does not authorize an automation to run.
pub struct CandidateDescriptor<'a> {
    pub flow_id: &'a str,
    pub kind: Kind,
    pub owner: &'a Owner,
    pub package: Option<&'a str>,
    pub approved_version: Option<u32>,
    pub code_hash: Option<[u8; 32]>,
    pub install_id: Option<&'a str>,
    pub expired: bool,
    pub catalog_qualified: Option<bool>,
    pub locally_eligible: bool,
    pub digest: [u8; 32],
}

impl fmt::Debug for CandidateDescriptor<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CandidateDescriptor")
            .finish_non_exhaustive()
    }
}

/// Local review input captured in one validated transaction. Gather findings
/// outside the transaction, then join them to this exact set of candidates.
pub struct Snapshot {
    pub(super) candidates: Candidates,
    effective_cutoff: i64,
    next_due_ms: Option<i64>,
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot").finish_non_exhaustive()
    }
}

impl Snapshot {
    pub fn run_id(&self) -> &str {
        &self.candidates.binding.summary.run_id
    }

    pub fn replacement_checks_pending(&self) -> bool {
        self.candidates.binding.summary.replacement_checks_pending
    }

    pub fn effective_cutoff(&self) -> i64 {
        self.effective_cutoff
    }

    pub fn next_due_ms(&self) -> Option<i64> {
        self.next_due_ms
    }

    pub fn held_count(&self) -> usize {
        self.candidates.rows.len()
    }

    pub fn candidates(&self) -> impl ExactSizeIterator<Item = CandidateDescriptor<'_>> {
        self.candidates.rows.iter().map(|row| {
            let current = row.standing.current.as_ref();
            CandidateDescriptor {
                flow_id: &row.flow_id,
                kind: row.kind,
                owner: &row.standing.owner,
                package: row.package.as_deref(),
                approved_version: row.approved_version,
                code_hash: current.map(|pin| pin.hash),
                install_id: current.and_then(|pin| pin.install.as_deref()),
                expired: row.time.expired,
                catalog_qualified: row.catalog.as_ref().map(|catalog| catalog.qualified),
                locally_eligible: row.locally_eligible && !self.candidates.replacement_veto,
                digest: row.digest,
            }
        })
    }

    pub fn join(&self, findings: &[Finding]) -> Result<Join> {
        findings::join(&self.candidates, findings)
    }
}

/// Read from an existing transaction on the store used to capture `epoch`.
/// An unrecorded crossing returns no summary, candidate set or held count.
/// Use [`Advancement::advance_store`] after leaving the read transaction to
/// preserve the crossing observed in this snapshot.
pub fn read_snapshot(tx: &Transaction<'_>, epoch: CatalogEpoch<'_>) -> Result<SnapshotRead> {
    match read::read(epoch.store, tx)? {
        read::Snapshot::NotHeld => Ok(SnapshotRead::NotHeld),
        read::Snapshot::AdvancementNeeded(crossing) => {
            veto_for_run(tx, &crossing.run_id)?;
            Ok(SnapshotRead::AdvancementNeeded(Advancement(crossing)))
        }
        read::Snapshot::Ready {
            binding,
            effective_cutoff,
            next_due_ms,
        } => compose(tx, epoch, binding, effective_cutoff, next_due_ms, None)
            .map(SnapshotRead::Ready),
    }
}

/// Open a writer only if the read snapshot observes an unrecorded crossing.
/// A snapshot made by the writer is returned only after commit succeeds.
pub fn read_store(store: &Store) -> Result<Option<Snapshot>> {
    let result = store.read(|conn| {
        let epoch = CatalogEpoch::capture(store);
        let tx = conn.unchecked_transaction()?;
        let result = read_snapshot(&tx, epoch)?;
        tx.commit()?;
        Ok(result)
    })?;
    match result {
        SnapshotRead::NotHeld => Ok(None),
        SnapshotRead::Ready(snapshot) => Ok(Some(snapshot)),
        SnapshotRead::AdvancementNeeded(observed) => observed.advance_store(store),
    }
}

pub(super) fn compose(
    tx: &Transaction<'_>,
    epoch: CatalogEpoch<'_>,
    binding: Box<Binding>,
    effective_cutoff: i64,
    next_due_ms: Option<i64>,
    evidence: Option<ReleaseEvidence<'_>>,
) -> Result<Snapshot> {
    let candidates = candidates::read_bound(
        epoch.store,
        tx,
        epoch.epoch,
        binding,
        effective_cutoff,
        evidence,
    )?;
    Ok(Snapshot {
        candidates,
        effective_cutoff,
        next_due_ms,
    })
}

#[cfg(test)]
pub(in crate::restore_at_rest) mod tests;
