//! Reuse a completed review on the Flows page without contacting its providers.

use std::sync::Mutex;

use basal_core::restore_at_rest::review::{
    self, CatalogEpoch, Finding, OwnKeyCache, Recompute, Review, Snapshot, SnapshotRead,
};
use basal_proto::util::lock;

use super::{OpError, evidence};
use crate::module::Module;

#[derive(Default)]
pub(crate) struct RowReviewCache {
    rows: Mutex<Option<Cached>>,
    pub(super) keys: OwnKeyCache,
}

struct Cached {
    run: String,
    id: String,
    findings: Vec<Finding>,
}

pub(super) enum Rechecked {
    Released,
    DifferentRun,
    Changed,
    Current(Box<Review>),
}

impl Module {
    pub(super) fn saved_restore_findings(
        &self,
        snapshot: &Snapshot,
        id: &str,
    ) -> Result<Option<(Vec<Finding>, Review)>, OpError> {
        let cached = lock(&self.restore_review.rows);
        let Some(saved) = cached
            .as_ref()
            .filter(|saved| saved.run == snapshot.run_id() && saved.id == id)
        else {
            return Ok(None);
        };
        match snapshot
            .recheck(id, &saved.findings)
            .map_err(|error| evidence::core_error(self, error))?
        {
            Recompute::Current(review) => Ok(Some((saved.findings.clone(), review))),
            _ => Ok(None),
        }
    }

    pub(super) fn remember_restore_review(
        &self,
        run: &str,
        id: &str,
        findings: &[Finding],
    ) -> Result<Rechecked, OpError> {
        // Serialize the local recheck with publication and release so an older
        // snapshot cannot put a review back after it has ended.
        let mut cached = lock(&self.restore_review.rows);
        let Some(snapshot) = evidence::read_snapshot(self)? else {
            return Ok(Rechecked::Released);
        };
        if snapshot.run_id() != run {
            return Ok(Rechecked::DifferentRun);
        }
        let Recompute::Current(review) = snapshot
            .recheck(id, findings)
            .map_err(|error| evidence::core_error(self, error))?
        else {
            return Ok(Rechecked::Changed);
        };
        if cached.as_ref().is_none_or(|saved| saved.id != id) {
            *cached = Some(Cached {
                run: run.to_owned(),
                id: id.to_owned(),
                findings: findings.to_vec(),
            });
            self.rt.store().overview_changes().publish();
        }
        Ok(Rechecked::Current(Box::new(review)))
    }

    pub(super) fn forget_restore_review(&self) {
        if lock(&self.restore_review.rows).take().is_some() {
            self.rt.store().overview_changes().publish();
        }
    }

    pub(in crate::ops) fn read_restore_rows<T>(
        &self,
        project: bool,
        read: impl FnOnce(&rusqlite::Connection, Option<&Review>) -> basal_core::Result<T>,
    ) -> basal_core::Result<T> {
        let store = self.rt.store();
        if !project {
            return store.read(|conn| read(conn, None));
        }
        let cached = lock(&self.restore_review.rows);
        let Some(saved) = cached.as_ref() else {
            drop(cached);
            return store.read(|conn| read(conn, None));
        };
        store.read(|conn| {
            let epoch = CatalogEpoch::capture(store);
            let tx = conn.unchecked_transaction()?;
            // Read the inputs and rows from the same snapshot. If a reminder
            // became due or a held instance expired, a review request must
            // record that change before the overview can show the new review.
            let review = match review::read_snapshot(&tx, epoch)? {
                SnapshotRead::Ready(snapshot) if snapshot.run_id() == saved.run => {
                    match snapshot.recheck(&saved.id, &saved.findings)? {
                        Recompute::Current(review) => Some(review),
                        _ => None,
                    }
                }
                _ => None,
            };
            let rows = read(&tx, review.as_ref())?;
            tx.commit()?;
            Ok(rows)
        })
    }
}
