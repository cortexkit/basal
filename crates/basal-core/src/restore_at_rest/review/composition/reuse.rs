//! Rechecks a review in the caller's store write transaction.

use std::fmt;

use rusqlite::Transaction;

use super::{CatalogEpoch, Snapshot, advance, compose};
use crate::catalog_consumer::held::release::ReleaseEvidence;
use crate::restore_at_rest::review::{Finding, Rejection, Review, findings};
use crate::{Result, Store};

pub enum Recompute {
    Current(Review),
    Stale,
    Rejected(Rejection),
}

impl fmt::Debug for Recompute {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Current(_) => f.debug_struct("Recompute::Current").finish_non_exhaustive(),
            Self::Stale => f.write_str("Recompute::Stale"),
            Self::Rejected(rejection) => f
                .debug_tuple("Recompute::Rejected")
                .field(rejection)
                .finish(),
        }
    }
}

/// Recompute from findings gathered before the transaction. `tx` must come
/// from `store.write` or `store.write_after_commit`. If a reminder became due
/// or a held instance reached its end, the caller can commit the new cutoff
/// even though the review is stale. Do not publish the outcome until the
/// caller's transaction commits.
pub fn recompute(
    store: &Store,
    tx: &Transaction<'_>,
    old_review_id: &str,
    findings: &[Finding],
) -> Result<Recompute> {
    let epoch = CatalogEpoch::capture(store);
    recompute_inner(tx, epoch, old_review_id, findings, None)
}

pub(in crate::restore_at_rest) fn recompute_with_evidence(
    tx: &Transaction<'_>,
    epoch: CatalogEpoch<'_>,
    old_review_id: &str,
    findings: &[Finding],
    evidence: ReleaseEvidence<'_>,
) -> Result<Recompute> {
    recompute_inner(tx, epoch, old_review_id, findings, Some(evidence))
}

fn recompute_inner(
    tx: &Transaction<'_>,
    epoch: CatalogEpoch<'_>,
    old_review_id: &str,
    findings: &[Finding],
    evidence: Option<ReleaseEvidence<'_>>,
) -> Result<Recompute> {
    let advance::Outcome::Ready {
        binding,
        effective_cutoff,
        next_due_ms,
        recorded: false,
    } = advance::advance(tx, None)?
    else {
        return Ok(Recompute::Stale);
    };

    let snapshot = compose(tx, epoch, binding, effective_cutoff, next_due_ms, evidence)?;
    snapshot.recheck(old_review_id, findings)
}

impl Snapshot {
    /// Reuse findings only for the same candidates and review revision.
    pub fn recheck(&self, review_id: &str, findings: &[Finding]) -> Result<Recompute> {
        Ok(match self.join(findings)? {
            findings::Join::Review(review) if review.review_id() == review_id => {
                Recompute::Current(review)
            }
            findings::Join::Review(_) | findings::Join::Rejected(Rejection::DigestMismatch) => {
                Recompute::Stale
            }
            findings::Join::Rejected(rejection) => Recompute::Rejected(rejection),
        })
    }
}
