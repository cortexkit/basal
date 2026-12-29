//! Attach the package-specific Catalog evidence to the held candidates.

use std::collections::BTreeMap;

use rusqlite::Transaction;

use crate::catalog_consumer::held::release::{
    ReleaseEvidence,
    set::{CatalogEvidenceEpoch, CatalogPackageEvidence, CatalogSet},
};
use crate::{Result, Store};

use super::{Binding, Kind, LocalCandidate};

type Packages = BTreeMap<(String, Option<u32>), CatalogPackageEvidence>;

pub(super) fn read(
    store: &Store,
    tx: &Transaction<'_>,
    binding: &Binding,
    epoch: CatalogEvidenceEpoch,
    evidence: Option<ReleaseEvidence<'_>>,
    rows: &[LocalCandidate],
) -> Result<Packages> {
    // Read Catalog after the other local facts, so the set's final epoch
    // check covers the entire candidate read, not only the marker lookup.
    let pins = rows.iter().filter_map(|row| {
        row.package
            .as_deref()
            .filter(|_| is_catalog(row.kind))
            .map(|package| (package, row.approved_version))
    });
    Ok(
        match store.held_catalog_set(tx, binding, epoch, evidence, pins)? {
            CatalogSet::Available(evidence) | CatalogSet::Unavailable(evidence) => evidence,
        },
    )
}

pub(super) fn is_catalog(kind: Kind) -> bool {
    matches!(kind, Kind::CatalogCopy | Kind::CatalogTemplate)
}
