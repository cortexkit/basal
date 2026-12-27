//! Attach the package-specific Catalog evidence to the held candidates.

use rusqlite::Transaction;

use crate::catalog_consumer::held::release::set::{CatalogEvidenceEpoch, CatalogSet};
use crate::{Result, Store};

use super::{Binding, Candidate, Kind};

pub(super) fn apply(
    store: &Store,
    tx: &Transaction<'_>,
    binding: &Binding,
    epoch: CatalogEvidenceEpoch,
    rows: &mut [Candidate],
) -> Result<()> {
    // Read Catalog after the other local facts, so the set's final epoch
    // check covers the entire candidate read, not only the marker lookup.
    let pins = rows.iter().filter_map(|row| {
        row.package
            .as_deref()
            .filter(|_| is_catalog(row.kind))
            .map(|package| (package, row.approved_version))
    });
    let evidence = match store.held_catalog_set(tx, binding, epoch, pins)? {
        CatalogSet::Available(evidence) | CatalogSet::Unavailable(evidence) => evidence,
    };
    for row in rows.iter_mut().filter(|row| is_catalog(row.kind)) {
        row.catalog = row.package.as_ref().and_then(|package| {
            evidence
                .get(&(package.clone(), row.approved_version))
                .cloned()
        });
        row.locally_eligible &= row.catalog.as_ref().is_some_and(|facts| facts.qualified);
    }
    Ok(())
}

fn is_catalog(kind: Kind) -> bool {
    matches!(kind, Kind::CatalogCopy | Kind::CatalogTemplate)
}
