//! Attach the package-specific Catalog evidence to the held candidates.

use std::collections::BTreeMap;

use rusqlite::Transaction;

use crate::catalog_consumer::held::release::set::{
    CatalogEvidenceEpoch, CatalogPackageEvidence, CatalogSet,
};
use crate::restore_at_rest::catalog::Marker;
use crate::{Result, Store};

use super::{Binding, Kind, LocalCandidate};

type Packages = BTreeMap<(String, Option<u32>), CatalogPackageEvidence>;

pub(super) fn read(
    store: &Store,
    tx: &Transaction<'_>,
    binding: &Binding,
    epoch: CatalogEvidenceEpoch,
    marker: Option<&Marker>,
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
        match store.held_catalog_set(tx, binding, epoch, marker, pins)? {
            CatalogSet::Available(evidence) | CatalogSet::Unavailable(evidence) => evidence,
        },
    )
}

pub(super) fn is_catalog(kind: Kind) -> bool {
    matches!(kind, Kind::CatalogCopy | Kind::CatalogTemplate)
}
