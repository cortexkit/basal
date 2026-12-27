//! Local evidence for the flows listed in the stored restore summary.

use std::fmt;

use rusqlite::{Row, Transaction, types::FromSql};

use crate::catalog_consumer::held::release::set::{CatalogEvidenceEpoch, CatalogPackageEvidence};
use crate::{CoreError, Result, Store};

use super::super::{
    binding::{self, Binding, Evidence},
    serving::validate_serving,
};

mod catalog;
mod standing;
#[cfg(test)]
mod tests;
mod time;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Ordinary,
    Packaged,
    CatalogCopy,
    CatalogTemplate,
}

pub(crate) struct Candidate {
    pub(crate) flow_id: String,
    pub(crate) kind: Kind,
    pub(crate) package: Option<String>,
    pub(crate) approved_version: Option<u32>,
    pub(crate) standing: standing::Facts,
    pub(crate) time: time::Facts,
    pub(crate) catalog: Option<CatalogPackageEvidence>,
    pub(crate) locally_eligible: bool,
}

impl fmt::Debug for Candidate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Candidate").finish_non_exhaustive()
    }
}

pub(crate) struct Candidates {
    pub(crate) binding: Box<Binding>,
    pub(crate) rows: Vec<Candidate>,
}

impl fmt::Debug for Candidates {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Candidates").finish_non_exhaustive()
    }
}

/// Read the held set in the caller's transaction. No held binding is distinct
/// from a valid held binding with zero rows.
/// Capture the Catalog epoch before establishing a read snapshot, or on entry
/// to a transaction that already holds SQLite's writer.
pub(crate) fn read(
    store: &Store,
    tx: &Transaction<'_>,
    epoch: CatalogEvidenceEpoch,
) -> Result<Option<Candidates>> {
    let Evidence::Held(binding) = binding::load_binding(tx)? else {
        return Ok(None);
    };
    validate_serving(tx, &binding)?;

    let mut statement = tx.prepare_cached(
        "SELECT f.package, f.approved_version,
                EXISTS (SELECT 1 FROM catalog_copies c WHERE c.flow_id=f.flow_id),
                EXISTS (SELECT 1 FROM package_versions p
                        WHERE p.package=f.package AND p.version=f.approved_version),
                EXISTS (SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id)
                 AND EXISTS (SELECT 1 FROM catalog_installs i WHERE i.package=f.package)
         FROM flows f WHERE f.flow_id=?1",
    )?;
    let times = time::ReviewTimes::new(&binding);
    let mut rows = Vec::with_capacity(binding.summary.held_flow_ids.len());
    for flow_id in &binding.summary.held_flow_ids {
        let mut query = statement.query([flow_id])?;
        let row = query
            .next()?
            .ok_or_else(|| CoreError::Corrupt("missing restore candidate flow".into()))?;
        rows.push(candidate(tx, flow_id, row, &times)?);
    }
    catalog::apply(store, tx, &binding, epoch, &mut rows)?;
    Ok(Some(Candidates { binding, rows }))
}

fn candidate(
    tx: &Transaction<'_>,
    flow_id: &str,
    row: &Row<'_>,
    times: &time::ReviewTimes<'_>,
) -> Result<Candidate> {
    const INVALID_VERSION: &str = "invalid restore candidate approved version";
    let package: Option<String> = decode_field(row, 0, "invalid restore candidate package")?;
    let approved_version = decode_field(row, 1, INVALID_VERSION)?;
    if approved_version == Some(0) {
        return Err(CoreError::Corrupt(INVALID_VERSION.into()));
    }

    let catalog_copy = decode_field(row, 2, "invalid restore candidate copy presence")?;
    let registered_package = decode_field(row, 3, "invalid restore candidate package presence")?;
    let catalog_template = decode_field(row, 4, "invalid restore candidate template presence")?;
    let kind = match (catalog_copy, registered_package, catalog_template) {
        (true, _, _) => Kind::CatalogCopy,
        (_, true, _) => Kind::Packaged,
        (_, _, true) => Kind::CatalogTemplate,
        _ if package.is_some() => Kind::Packaged,
        _ => Kind::Ordinary,
    };

    let (standing, manifest) = standing::read(tx, flow_id, package.as_deref(), approved_version)?;
    let time = times.read(tx, flow_id, manifest.as_deref())?;
    let locally_eligible = standing.allows(approved_version, registered_package) && time.allows();
    Ok(Candidate {
        flow_id: flow_id.into(),
        kind,
        package,
        approved_version,
        standing,
        time,
        catalog: None,
        locally_eligible,
    })
}

fn decode_field<T: FromSql>(row: &Row<'_>, index: usize, message: &'static str) -> Result<T> {
    row.get(index)
        .map_err(|_| CoreError::Corrupt(message.into()))
}
